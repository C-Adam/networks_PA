import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** Helpers shared by the Tracker and the Peer: line I/O, chunk files and summaries. */
public class Protocol {
    public static final int CHUNK_SIZE = 10 * 1024;
    private static final String CHUNK_PREFIX = "chunk_";
    private static final String CHUNK_SUFFIX = ".bin";
    private static final int COPY_BUFFER = 64 * 1024;

    public static void writeLine(DataOutputStream out, String text) throws IOException {
        out.write((text + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    public static String nextLine(DataInputStream in) throws IOException {
        ByteArrayOutputStream collected = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') {
            if (b != '\r') {
                collected.write(b);
            }
        }
        if (b == -1 && collected.size() == 0) {
            throw new IOException("Connection closed.");
        }
        return new String(collected.toByteArray(), StandardCharsets.UTF_8);
    }

    public static byte[] readBlock(DataInputStream in, int length) throws IOException {
        byte[] block = new byte[length];
        in.readFully(block);
        return block;
    }

    public static File chunkPath(File dir, int chunkId) {
        return new File(dir, String.format(CHUNK_PREFIX + "%06d" + CHUNK_SUFFIX, chunkId));
    }

    public static boolean isChunkFile(File file) {
        String name = file.getName();
        return name.startsWith(CHUNK_PREFIX) && name.endsWith(CHUNK_SUFFIX);
    }

    /** Returns the ids of every chunk stored in the directory, in ascending order. */
    public static List<Integer> listChunkIds(File dir) {
        List<Integer> found = new ArrayList<>();
        File[] entries = dir.listFiles();
        if (entries == null) {
            return found;
        }
        for (File entry : entries) {
            if (!isChunkFile(entry)) {
                continue;
            }
            String name = entry.getName();
            String digits = name.substring(CHUNK_PREFIX.length(), name.length() - CHUNK_SUFFIX.length());
            try {
                found.add(Integer.parseInt(digits));
            } catch (NumberFormatException skip) {
                // not one of ours; ignore it
            }
        }
        Collections.sort(found);
        return found;
    }

    public static void deleteChunkFiles(File dir) {
        File[] entries = dir.listFiles();
        if (entries == null) {
            return;
        }
        for (File entry : entries) {
            if (isChunkFile(entry)) {
                entry.delete();
            }
        }
    }

    public static byte[] loadChunk(File dir, int chunkId) throws IOException {
        File file = chunkPath(dir, chunkId);
        byte[] bytes = new byte[(int) file.length()];
        try (DataInputStream source = new DataInputStream(new FileInputStream(file))) {
            source.readFully(bytes);
        }
        return bytes;
    }

    public static void storeChunk(File dir, int chunkId, byte[] bytes) throws IOException {
        try (FileOutputStream sink = new FileOutputStream(chunkPath(dir, chunkId))) {
            sink.write(bytes);
        }
    }

    public static String joinIds(List<Integer> ids) {
        return ids.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    public static List<Integer> splitIds(String text) {
        List<Integer> ids = new ArrayList<>();
        if (text.isEmpty()) {
            return ids;
        }
        for (String piece : text.split(",")) {
            ids.add(Integer.parseInt(piece));
        }
        return ids;
    }

    public static void saveSummary(File peerDir, File chunkDir, String peerId, int totalChunks)
            throws IOException {
        List<Integer> held = listChunkIds(chunkDir);
        String report = "Peer: " + peerId + "\n"
                + "Total file chunks: " + totalChunks + "\n"
                + "Chunks held (" + held.size() + "):\n"
                + joinIds(held) + "\n";
        try (FileOutputStream sink = new FileOutputStream(new File(peerDir, "summary.txt"))) {
            sink.write(report.getBytes(StandardCharsets.UTF_8));
        }
    }

    /** True when ids 0..totalChunks-1 are all present with nothing missing. */
    public static boolean hasEveryChunk(File chunkDir, int totalChunks) {
        List<Integer> held = listChunkIds(chunkDir);
        if (held.size() != totalChunks) {
            return false;
        }
        for (int expected = 0; expected < totalChunks; expected++) {
            if (held.get(expected) != expected) {
                return false;
            }
        }
        return true;
    }

    /** Concatenates all chunks, in order, into outputFile. Returns false if any are missing. */
    public static boolean stitchFile(File chunkDir, int totalChunks, File outputFile)
            throws IOException {
        if (!hasEveryChunk(chunkDir, totalChunks)) {
            return false;
        }

        File parent = outputFile.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        try (FileOutputStream sink = new FileOutputStream(outputFile)) {
            byte[] scratch = new byte[COPY_BUFFER];
            for (int id = 0; id < totalChunks; id++) {
                try (FileInputStream source = new FileInputStream(chunkPath(chunkDir, id))) {
                    int got;
                    while ((got = source.read(scratch)) != -1) {
                        sink.write(scratch, 0, got);
                    }
                }
            }
        }
        return true;
    }
}
