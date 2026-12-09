import java.io.*;
import java.nio.file.*;
import java.util.*;

/** Common wire-format helpers shared by tracker and peers. */
public final class Protocol {
    private Protocol() { }
    public static void require(String actual, String expected) throws IOException {
        if (!expected.equals(actual)) throw new IOException("Expected " + expected + ", got " + actual);
    }
    public static String filename(int id) { return String.format("%06d.part", id); }
    public static void store(Path directory, int id, byte[] data) throws IOException {
        Files.createDirectories(directory);
        Files.write(directory.resolve(filename(id)), data);
    }
    public static SortedSet<Integer> owned(Path directory, int count) throws IOException {
        SortedSet<Integer> ids = new TreeSet<>();
        if (!Files.exists(directory)) return ids;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "*.part")) {
            for (Path p : stream) {
                try { int id = Integer.parseInt(p.getFileName().toString().replace(".part", ""));
                      if (id >= 0 && id < count) ids.add(id); }
                catch (NumberFormatException ignored) { }
            }
        }
        return ids;
    }
    public static void summary(Path directory, int count) throws IOException {
        Files.writeString(directory.resolve("summary.txt"), owned(directory, count).toString() + System.lineSeparator());
    }
}
