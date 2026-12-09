import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Protocol {
    public static final int CHUNK_SIZE = 10 * 1024;

    private Protocol() {}

    public static File chunkFile(File folder, int chunkId) {
        return new File(folder, String.format("chunk_%06d.bin", chunkId));
    }

    // Wire format shared by every team member's Tracker/Peer: newline-terminated text
    // lines (same style as Stage 3) followed by raw bytes for chunk data.
    public static void writeLine(DataOutputStream output, String line) throws Exception {
        output.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    public static String readLine(DataInputStream input) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int value;
        while ((value = input.read()) != -1 && value != '\n') {
            if (value != '\r') {
                bytes.write(value);
            }
        }
        if (value == -1 && bytes.size() == 0) {
            throw new Exception("Connection closed.");
        }
        return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }

    public static byte[] readChunk(DataInputStream input, int size) throws Exception {
        if (size < 0 || size > CHUNK_SIZE) {
            throw new Exception("Invalid chunk size: " + size);
        }
        byte[] data = new byte[size];
        input.readFully(data);
        return data;
    }

    public static void writeChunk(DataOutputStream output, File folder, int chunkId)
            throws Exception {
        File file = chunkFile(folder, chunkId);
        byte[] data = Files.readAllBytes(file.toPath());
        output.write((data.length + "\n").getBytes(StandardCharsets.UTF_8));
        output.write(data);
        output.flush();
        System.out.println("Sent chunk " + chunkId);
    }

    public static void saveChunk(File folder, int chunkId, byte[] data) throws Exception {
        if (chunkId < 0 || data.length > CHUNK_SIZE) {
            throw new Exception("Invalid chunk " + chunkId + " size " + data.length);
        }
        folder.mkdirs();
        try (FileOutputStream output = new FileOutputStream(chunkFile(folder, chunkId))) {
            output.write(data);
        }
    }

    public static List<Integer> getChunkIds(File folder) {
        List<Integer> ids = new ArrayList<>();
        File[] files = folder.listFiles();
        if (files != null) {
            for (File file : files) {
                String name = file.getName();
                if (name.startsWith("chunk_") && name.endsWith(".bin")) {
                    try {
                        ids.add(Integer.parseInt(name.substring(6, name.length() - 4)));
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private static String makeIdList(List<Integer> ids) {
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) {
                text.append(',');
            }
            text.append(ids.get(i));
        }
        return text.toString();
    }

    public static void sendChunkList(DataOutputStream output, File chunkFolder)
            throws Exception {
        List<Integer> ids = getChunkIds(chunkFolder);
        writeLine(output, "list");
        writeLine(output, makeIdList(ids));
        System.out.println("Sent chunk ID list (" + ids.size() + " chunks)");
    }

    public static List<Integer> readChunkList(DataInputStream input) throws Exception {
        if (!readLine(input).equals("list")) {
            throw new Exception("Neighbor did not send a chunk ID list.");
        }
        String line = readLine(input);
        List<Integer> ids = new ArrayList<>();
        if (!line.isEmpty()) {
            for (String part : line.split(",")) {
                ids.add(Integer.parseInt(part.trim()));
            }
        }
        Collections.sort(ids);
        System.out.println("Received chunk ID list (" + ids.size() + " chunks)");
        return ids;
    }

    public static void writeSummary(File peerFolder, String peerId, int totalChunks,
            File chunkFolder) throws Exception {
        List<Integer> ids = getChunkIds(chunkFolder);
        String text = "Peer: " + peerId + "\n"
                + "Total file chunks: " + totalChunks + "\n"
                + "Chunks held (" + ids.size() + "):\n"
                + makeIdList(ids) + "\n";
        peerFolder.mkdirs();
        try (FileOutputStream output = new FileOutputStream(new File(peerFolder, "summary.txt"))) {
            output.write(text.getBytes(StandardCharsets.UTF_8));
        }
    }

    public static boolean assembleFile(File chunkFolder, int totalChunks, File outputFile)
            throws Exception {
        List<Integer> ids = getChunkIds(chunkFolder);
        if (ids.size() != totalChunks) {
            return false;
        }
        for (int i = 0; i < totalChunks; i++) {
            if (ids.get(i) != i) {
                return false;
            }
        }

        File parent = outputFile.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        try (FileOutputStream output = new FileOutputStream(outputFile)) {
            byte[] buffer = new byte[65536];
            for (int i = 0; i < totalChunks; i++) {
                try (FileInputStream input = new FileInputStream(chunkFile(chunkFolder, i))) {
                    int amount;
                    while ((amount = input.read(buffer)) != -1) {
                        output.write(buffer, 0, amount);
                    }
                }
            }
        }
        return true;
    }
}
