package sockets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ReadmeIT
{
    @Test
    void runsPublishedExampleOnModulePath(@TempDir final Path directory) throws Exception
    {
        final String readme = Files.readString(Path.of("README.md"));
        final Matcher example = Pattern.compile("(?s)```java\\R(.*?)```").matcher(readme);
        assertTrue(example.find());
        final Path source = Files.writeString(directory.resolve("Echo.java"), example.group(1));
        final Path output = directory.resolve("output.log");
        final Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        final Process process = new ProcessBuilder(java.toString(), "--module-path", System.getProperty("library.jar"),
                "--add-modules", "sockets", source.toString())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try
        {
            assertTrue(process.waitFor(25, TimeUnit.SECONDS));
            final String result = Files.readString(output);
            assertEquals(0, process.exitValue(), result);
            assertTrue(result.contains("Echo verified"), result);
        }
        finally
        {
            process.destroyForcibly();
        }
    }
}
