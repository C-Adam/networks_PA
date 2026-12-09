import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Common wire-format and file helpers shared by tracker and peers. Control messages are "\n"-terminated text lines. */
public final class Protocol {
    private Protocol() { }

    public static final int CHUNK_SIZE = 10 * 1024;

    // ---- wire helpers (same line style as Stage 3) ----
    public static void send(OutputStream out, String line) throws IOException {
        out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    public static String line(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') if (b != '\r') buf.write(b);
        if (b == -1 && buf.size() == 0) throw new EOFException("Connection closed.");
        return buf.toString(StandardCharsets.UTF_8);
    }

    public static void require(String actual, String expected) throws IOException {
        if (!expected.equals(actual)) throw new IOException("Expected " + expected + ", got " + actual);
    }

    public static byte[] bytes(InputStream in, int length) throws IOException {
        if (length < 0 || length > CHUNK_SIZE) throw new IOException("Bad chunk size " + length);
        byte[] data = new byte[length];
        new DataInputStream(in).readFully(data);
        return data;
    }

    // ---- chunk files ----
    public static String filename(int id) { return String.format("chunk_%06d.bin", id); }

    public static void store(Path directory, int id, byte[] data) throws IOException {
        Files.createDirectories(directory);
        Files.write(directory.resolve(filename(id)), data);
    }

    public static SortedSet<Integer> owned(Path directory, int count) throws IOException {
        SortedSet<Integer> ids = new TreeSet<>();
        if (!Files.exists(directory)) return ids;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "chunk_*.bin")) {
            for (Path p : stream) {
                String n = p.getFileName().toString();
                try {
                    int id = Integer.parseInt(n.substring(6, n.length() - 4));
                    if (id >= 0 && id < count) ids.add(id);
                } catch (NumberFormatException ignored) { }
            }
        }
        return ids;
    }

    public static String csv(Collection<Integer> ids) {
        StringJoiner j = new StringJoiner(",");
        for (int id : ids) j.add(Integer.toString(id));
        return j.toString();
    }

    public static List<Integer> parseCsv(String text) {
        List<Integer> ids = new ArrayList<>();
        if (text.isBlank()) return ids;
        for (String part : text.split(",")) ids.add(Integer.parseInt(part.trim()));
        return ids;
    }

    /** summary.txt: which chunk IDs this peer currently holds. */
    public static void summary(Path peerDir, Path chunkDir, String peerId, int count) throws IOException {
        SortedSet<Integer> ids = owned(chunkDir, count);
        Files.createDirectories(peerDir);
        Files.writeString(peerDir.resolve("summary.txt"),
                "Peer: " + peerId + "\n"
                + "Total file chunks: " + count + "\n"
                + "Chunks held (" + ids.size() + "):\n"
                + csv(ids) + "\n");
    }
}
