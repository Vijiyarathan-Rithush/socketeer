#!/usr/bin/env bash
set -euo pipefail
out=target/benchmark-results
mkdir -p "$out"
cp="target/test-classes:target/classes:$(cat target/benchmark-classpath)"
{
    java -version 2>&1
    uname -a
    lscpu 2>/dev/null || grep -m 1 "model name" /proc/cpuinfo
    echo "Runner: ${RUNNER_ENVIRONMENT:-local} ${RUNNER_NAME:-unknown}"
    echo "Mode: ${1:-smoke}"
} > "$out/environment.txt"
measure() {
    local name=$1
    shift
    java -cp "$cp" org.openjdk.jmh.Main -foe true -to 30s -rf json -rff "$out/$name.json" "$@"
}
measure_latency() {
    # Each variant runs once in every position. Keep startup flags local to the fork.
    local round offset variant flags
    local variants=(library-default jdk-default library-system jdk-system)
    local common=(-t 1 -f 1 -wi 4 -w 750ms -i 6 -r 1s -prof gc)
    for round in 0 1 2 3; do
        for offset in 0 1 3 2; do
            variant=${variants[(round + offset) % 4]}
            flags="-Xms256m -Xmx256m"
            if [[ $variant == *-system ]]; then
                flags+=" -Djdk.pollerMode=SYSTEM_THREADS"
            fi
            measure "latency-$round-$variant" "${common[@]}" StreamBenchmark \
                -p "implementation=${variant%-*}" -p size=64 -p transfer=echo -jvmArgs "$flags"
        done
    done
    python3 - "$out" "${variants[@]}" <<'PY' | tee "$out/latency-summary.tsv"
import json
import sys
from pathlib import Path
from statistics import median

print("variant", "p50_us", "p99_us", "p99_min_us", "p99_max_us", sep="\t")
for variant in sys.argv[2:]:
    samples = []
    for index in range(4):
        path = Path(sys.argv[1]) / f"latency-{index}-{variant}.json"
        result, = json.loads(path.read_text())
        metric = result["primaryMetric"]
        if metric["scoreUnit"] != "us/op":
            raise ValueError(f"Unexpected time unit in {path}")
        samples.append(metric["scorePercentiles"])
    p50 = [sample["50.0"] for sample in samples]
    p99 = [sample["99.0"] for sample in samples]
    values = median(p50), median(p99), min(p99), max(p99)
    print(variant, *(f"{value:.2f}" for value in values), sep="\t")
PY
}
case ${1:-smoke} in
    smoke)
        measure smoke -f 1 -wi 0 -i 1 -r 100ms 'StreamBenchmark' -p size=1024 -p transfer=echo
        measure poller-smoke -f 1 -wi 0 -i 1 -r 100ms StreamBenchmark -p size=64 -p transfer=echo \
            -jvmArgs "-Djdk.pollerMode=SYSTEM_THREADS"
        measure single-smoke -f 1 -wi 0 -i 1 -r 100ms StreamBenchmark -p transfer=single -p size=1
        measure connect-smoke -f 1 -wi 0 -i 1 -r 100ms 'ConnectBenchmark' -p implementation=jdk,library,jdkServer,libraryServer
        java -cp "$cp" sockets.benchmark.LoadProbe 10 > "$out/load-smoke.jsonl"
        ;;
    latency)
        measure_latency
        ;;
    full)
        common=(-f 3 -wi 5 -i 10 -w 1s -r 1s -prof gc)
        measure single "${common[@]}" StreamBenchmark -p transfer=single -p size=1
        measure echo "${common[@]}" StreamBenchmark -p transfer=echo
        measure throughput "${common[@]}" StreamBenchmark -p transfer=upload,duplex -p size=65536,1048576 -bm thrpt -tu s
        for count in 10 100 1000; do
            for fork in 1 2 3; do
                java -cp "$cp" sockets.benchmark.LoadProbe "$count" > "$out/load-$count-$fork.jsonl"
            done
        done
        for threads in 1 64; do
            measure "connect-$threads" "${common[@]}" ConnectBenchmark -t "$threads"
        done
        measure_latency
        ;;
    *) exit 2 ;;
esac
