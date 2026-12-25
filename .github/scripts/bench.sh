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
case ${1:-smoke} in
    smoke)
        measure smoke -f 1 -wi 0 -i 1 -r 100ms 'StreamBenchmark' -p size=1024 -p transfer=echo
        measure single-smoke -f 1 -wi 0 -i 1 -r 100ms StreamBenchmark -p transfer=single -p size=1
        measure connect-smoke -f 1 -wi 0 -i 1 -r 100ms 'ConnectBenchmark' -p implementation=jdk,library,jdkServer,libraryServer
        java -cp "$cp" sockets.benchmark.LoadProbe 10 > "$out/load-smoke.jsonl"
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
        ;;
    *) exit 2 ;;
esac
