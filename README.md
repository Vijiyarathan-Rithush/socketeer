# Socketeer

Native TCP connections and virtual-thread servers for Java 25. The runtime JAR requires only
`java.base`. Use it on the classpath or declare `requires sockets;` in a Java module.

## Installation

Build locally with `./mvnw clean install` while the first Maven Central release is pending.
The Maven coordinates for version 1.0.0 are:

```xml
<dependency>
    <groupId>io.github.vijiyarathan-rithush</groupId>
    <artifactId>socketeer</artifactId>
    <version>1.0.0</version>
</dependency>
```

## Loopback echo

Save this as `Echo.java`. Both listeners observe local lifecycle events. The server binds only
to loopback and lets the OS choose a free port. The client finishes sending before reading
the reply. The server continues writing after it observes EOF.

```java
import sockets.Client;
import sockets.Connection;
import sockets.ConnectionException;
import sockets.Endpoint;
import sockets.Event;
import sockets.Server;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;

public final class Echo
{
    public static void main(final String[] arguments) throws IOException, InterruptedException
    {
        final Server server = Server.builder()
                .bind(Endpoint.of("127.0.0.1", 0))
                .readTimeout(Duration.ofSeconds(5))
                .onEvent(Echo::observe)
                .handle(connection ->
                {
                    connection.input().transferTo(connection.output());
                    connection.output().flush();
                })
                .build();

        try (server)
        {
            server.start();
            final Client client = Client.builder()
                    .endpoint(server.boundEndpoint())
                    .readTimeout(Duration.ofSeconds(5))
                    .onEvent(Echo::observe)
                    .build();

            try (final Connection connection = client.connect())
            {
                final byte[] bytes = "Hello TCP".getBytes(StandardCharsets.UTF_8);
                connection.output().write(bytes);
                connection.output().flush();
                connection.shutdownOutput();
                final byte[] reply = connection.input().readNBytes(bytes.length);
                if (!Arrays.equals(bytes, reply) || connection.input().read() != -1)
                {
                    throw new IOException("Unexpected echo");
                }
            }
            catch (final ConnectionException failure)
            {
                System.err.println(failure.getCause());
                throw failure;
            }
        }
        if (!server.awaitTermination(Duration.ofSeconds(10)))
        {
            throw new IOException("Handlers still running");
        }
        System.out.println("Echo verified");
    }

    private static void observe(final Event event)
    {
        if (event instanceof Event.Failure failure)
        {
            System.err.println(failure.operation() + " failed at " + failure.endpoint());
            return;
        }
        System.out.println(event);
    }
}
```

After packaging, run `java -cp target/socketeer-1.0.0.jar Echo.java`. The integration suite
also executes this exact example against the packaged module.

## Stream contract

TCP delivers ordered bytes. A read can combine writes or return just part of a write.
A single-byte read returns -1 at EOF. Check the length returned by `readNBytes` too.
The application defines framing. For large transfers, keep reading while the peer writes
or limit the amount sent before reading. Two peers writing large buffers can block each other.

Reads and writes block. The adapters forward byte arrays directly to JDK streams. Flush an
application buffer before a protocol turn or half-close. A flush does not confirm delivery.
There is no write deadline. Closing a connection unblocks pending socket I/O.
A timeout bounds one blocking read, so a sequence of reads can take longer.

V1 covers TCP only. Applications supply framing, encryption, authentication and higher-level
protocols. There are no codecs, message events, retries, reconnects, pools or UDP support.

## Ownership and concurrency

| Type | Owner and contract |
| --- | --- |
| `Endpoint` | Immutable textual host and port. Equality uses exact spelling. Construction skips DNS. `toSocketAddress()` attempts resolution and may return an unresolved address. IPv6 input is unbracketed. |
| `Client` | Immutable and reusable concurrently. Each `connect()` makes one attempt and hands ownership to the caller. Close each returned connection. |
| `Connection` | One reader and one writer may operate concurrently. Coordinate more users externally. Closing either stream closes the socket. The process-local ID and endpoints survive close. |
| `Server` | Owns the listener and accepted connections. One virtual thread accepts sockets. Each admitted socket gets a virtual thread for setup and handler execution. The handler borrows the connection until it returns. |
| `Event` | Sealed observations with timestamps and endpoint snapshots. Listener state shared between threads needs coordination. |

The single exported package holds the public types. Package-private socket setup and event
dispatch support them. The server reserves a slot before starting the worker and releases
it after cleanup. Socket setup runs outside the shared registration lock. During forced shutdown,
a socket closed before setup produces no connection events. Use `Connection.id()` to distinguish
connections because the virtual workers share the name `tcp-handler`. Virtual threads do not keep a JVM alive.

**Connection lifecycle.** OPEN can transition to INPUT_SHUTDOWN or OUTPUT_SHUTDOWN.
Closing the other half closes the socket. Full close is idempotent from any state.
Remote EOF alone leaves the output usable. Local state cannot prove remote reachability.

**Server lifecycle.** NEW → STARTING → RUNNING → STOPPING → STOPPED. Start once.
Closing before startup or a failed bind ends in STOPPED. Repeated starts fail with
`IllegalStateException`. Read the actual address via `boundEndpoint()` after binding.
`close()` stops admission and starts a graceful drain. After the grace period, the server
closes remaining sockets and interrupts workers before dispatching forced disconnects. Zero requests immediate forced cleanup.
Use `awaitTermination(Duration)` outside callbacks. Zero polls, a negative wait is invalid.
A false result means work remains. User code that ignores interruption can delay termination.

### Configuration

Builders require an endpoint and, for servers, a handler. Use positive whole numbers for
limits. Durations are rounded up to milliseconds in the range 0 to 2147483647.
Invalid settings fail before opening sockets. Unsupported socket options fail setup.

| Setting | Default | Meaning |
| --- | --- | --- |
| `endpoint` / `bind` | required | Ports 1 through 65535. Port 0 and wildcard addresses are for servers only. `Endpoint.any(0)` exposes all available interfaces. |
| `connectTimeout` | 5 s | Strictly positive TCP timeout, excluding prior DNS resolution. |
| `readTimeout` | zero | No read deadline. A positive timeout raises a recoverable `SocketTimeoutException`. |
| `shutdownGracePeriod` | 5 s | Maximum graceful drain before forced socket closure. |
| `backlog` | 128 | OS-dependent pending connection hint. |
| `maxConnections` | 1024 | Maximum occupied slots including setup and cleanup. Excess accepted sockets close immediately. |
| `tcpNoDelay` | true | Disable Nagle. |
| `keepAlive` | false | Use OS keepalive probes when enabled. |

### Events and errors

ServerStarted precedes accepted connections. Each established socket reports Connected,
optional Failure events and one Disconnected. ServerStopped follows handler cleanup for a
started server. There is no global ordering between sockets or TCP peers. A failed bind or
connect emits Failure without creating a connection. Expected socket closure during shutdown
is normal. Disconnect reasons distinguish local close, observed EOF on normal completion,
handler completion, handler failure, terminal I/O failure and forced shutdown.

Observers run synchronously in registration order on the thread reporting the transition.
Start and connect use their caller, handlers use virtual threads and I/O failures use the
calling thread. Shutdown and accept failures may use separate virtual threads.
Keep callbacks short. They may initiate close, including reentrantly. Runtime exceptions
from observers are reported through System.Logger and isolated from other listeners.
An uncaught handler exception ends only its own connection.

Catch `sockets.BindException` or `ConnectionException` for setup errors. Both extend
`IOException` and retain the JDK cause. Stream operations propagate original exceptions.
Check suppressed exceptions when cleanup also fails.

## Development

Use JDK 25 without preview features. The wrapper downloads Maven 3.9.11 and checks its hash.
The first build needs access to Maven Central. Network tests use ephemeral loopback ports.

| Task | Linux and macOS | Windows PowerShell |
| --- | --- | --- |
| Versions | `java -version`, `./mvnw -v` | `java -version`, `.\mvnw.cmd -v` |
| Compile | `./mvnw compile` | `.\mvnw.cmd compile` |
| Unit tests | `./mvnw test` | `.\mvnw.cmd test` |
| Loopback example | `./mvnw -Dtest=EchoExampleTest test` | `.\mvnw.cmd -Dtest=EchoExampleTest test` |
| All JARs | `./mvnw package` | `.\mvnw.cmd package` |
| Javadocs | `./mvnw javadoc:javadoc` | `.\mvnw.cmd javadoc:javadoc` |
| Clean verification | `./mvnw -B -ntp clean verify` | `.\mvnw.cmd -B -ntp clean verify` |
| Benchmark compilation | `./mvnw -Pbenchmarks test-compile` | `.\mvnw.cmd -Pbenchmarks test-compile` |

Verification checks Java and dependency policy, compiles with warnings as errors, runs
Surefire, creates binary, source and strict Javadoc JARs, runs Failsafe and writes the runtime
dependency tree. Inspect `target/*.jar`, `target/reports/apidocs/`, `target/surefire-reports/`,
`target/failsafe-reports/` and `target/runtime-dependencies.txt`. Builds never deploy.

### Performance

Reuse a built client for repeated connections. It parses numeric IP literals once and leaves
hostnames and scoped IPv6 resolution to the JDK on each attempt. A fixed server binding is
shared across accepted connections. Wildcard bindings preserve the actual local interface.
Endpoint text is created on demand, including when a listener observes a connection.

For a busy stream, reuse a byte array and process the count returned by each read. An
application with a known byte count can call `readNBytes(buffer, offset, length)` and check
the result. Single-byte I/O reuses one scratch byte per direction on first use. Each such
call still reaches the socket. Use bulk operations whenever the application can batch data.

After benchmark compilation, run `.github/scripts/bench.sh smoke` or
`.github/scripts/bench.sh full` on Linux. On Windows, use
`java -cp "target/test-classes;target/classes;$(Get-Content target/benchmark-classpath)" org.openjdk.jmh.Main StreamBenchmark -p size=1024 -p transfer=echo -f 1 -wi 1 -i 1`.
JMH and its generated code are confined to test scope. Run a clean build when switching profiles.

The full run uses three forks, five warmups, ten measurement iterations and the GC profiler.
Compare identical JDK and library loopback cases with verified payloads and matching socket
options. Single-byte samples exercise `read()` and `write(int)`. Bulk echo covers 64 B, 1 KiB,
64 KiB and 1 MiB. Upload includes an acknowledgement.
Duplex exchanges bounded windows in both directions. Multiply operations per second by the
payload size in MiB for per-direction throughput.

Connection cycles include a connect, one verified byte and close, with 1 or 64 callers.
The `jdk`, `library`, `one` and `five` client cases share the same sequential JDK peer.
The last two add one and five listeners. Compare `jdkServer` with `libraryServer` separately.
Both use raw clients and a virtual thread for each accepted connection. GC numbers cover
the entire benchmark JVM, including both ends of each connection.

To isolate server admission on Linux, compile the benchmark profile and run the following
command. For comparisons across revisions, use one set of benchmark classes and change only
the library JAR. Alternate the order of runs to reduce the effect of changes in host load.

```bash
java -cp "target/socketeer-1.0.0.jar:target/test-classes:$(cat target/benchmark-classpath)" \
    org.openjdk.jmh.Main ConnectBenchmark -p implementation=libraryServer,jdkServer -t 64 \
    -wi 5 -w 1s -i 10 -r 1s -f 3 -prof gc -foe true -to 30s \
    -jvmArgs "-Xms256m -Xmx256m" -rf json -rff target/server.json
```

The load probe uses virtual threads with 10, 100 and 1000 clients. Its idle heap snapshot includes garbage and both peers.
Use JFR for retention analysis. The probe includes task scheduling in active time.

Inspect `target/benchmark-results/` for JSON, JSON Lines and environment details. Compare
medians, tail percentiles and allocations on the same hardware and JDK. Shared runners check
correctness only. Establish regression thresholds on a stable dedicated runner.

### Tuning small-message latency on OpenJDK 25

For an application with frequent small request/reply exchanges, measure how the JVM waits
for socket readiness. On Linux with OpenJDK 25.0.2, `-Djdk.pollerMode=SYSTEM_THREADS`
uses dedicated system threads for polling. Socket handlers still run on virtual threads.
The switch affects all socket users in the JVM and can change thread usage and throughput.
Socketeer leaves the process setting to the application.

Run the comparison on the target host with Bash and Python 3. Use a clean environment
without inherited JVM tuning flags.

```bash
./mvnw -B -ntp -Pbenchmarks clean test-compile
.github/scripts/bench.sh latency
```

One client verifies each 64-byte echo over an established loopback connection. Four rounds
rotate the order of Socketeer and direct JDK sockets with default and system polling.
Each case gets a fresh JVM per round. `target/benchmark-results/latency-summary.tsv`
shows the median of the four p50 values, the median of the four p99 values and the p99
range in microseconds. The JSON files preserve individual results and JVM arguments.

If the setting improves p99 for your workload, test it with the expected connection count
and traffic before enabling it in production. Pass the flag before `-jar`, for example
`java -Djdk.pollerMode=SYSTEM_THREADS -jar app.jar`. Remove the flag to restore the
JVM default. This is an OpenJDK implementation option. Recheck it on other builds or platforms.

## GitHub Actions and releases

```mermaid
flowchart TD
    A["PR, main, tag, schedule or manual"] --> B["Verify and package"]
    A --> C["Benchmark smoke"]
    C --> D["Scheduled or requested full run"]
    B --> E{"Manual protected tag release?"}
    C --> E
    E -->|Yes| F["Environment approval"]
    F --> G["Sign verified bytes"]
    G --> H["Maven Central"]
    H --> I["GitHub Release"]
```

Use short-lived branches and pull requests to protected main. Require both jobs, review public
API changes, update this README and assess SemVer impact. There are no feature-branch push
jobs duplicating PR runs. Main, PRs, version tags, weekly and manual runs verify the project.
Only Maven dependencies are cached. The verification artifact retains JUnit XML, diagnostics,
Javadocs and dependency reports for 30 days. The verified package lasts 7 days on PRs and 30
otherwise. Benchmark results last 90 days. A smoke run and a disposable-key signing dry run
are required. Weekly and opted-in manual runs also execute full measurements.

Use a protected `vMAJOR.MINOR.PATCH` tag on a reviewed main commit matching the POM.
A tag push validates only. To release, manually run the workflow **on that tag** with
`publish` selected. After approval the job verifies SHA-256, signs the exact package with
GPG, uploads to Maven Central, waits for publication and creates a GitHub Release.
The bundle contains the POM, binary, sources, Javadocs, signatures and checksums.
Existing versions block publication. If the status is uncertain, inspect Central before
retrying. Recover a failed GitHub Release separately if Central already published.
Ship corrections under a new version. Snapshot publication is disabled.

Maintainers must protect main and release tags against unreviewed changes, configure required
reviews and restrict the `maven-central` environment to protected release tags with approval.
Verify the namespace in Central, distribute the signing public key and store only environment
secrets named `CENTRAL_USERNAME`, `CENTRAL_PASSWORD` (Central token pair), `GPG_PRIVATE_KEY`
(armored private key) and `GPG_PASSPHRASE`. Enable Actions and allow release creation.
Run `.github/scripts/package.sh v1.0.0` after verification and
`.github/scripts/central.sh dry-run v1.0.0` to test the release bundle offline with GnuPG.

## License

[MIT](LICENSE)
