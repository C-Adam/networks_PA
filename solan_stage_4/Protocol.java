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
        output.writeInt(data.length);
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
        output.writeInt(ids.size());
        for (int id : ids) {
            output.writeInt(id);
        }
        output.flush();
        System.out.println("Sent chunk ID list (" + ids.size() + " chunks)");
    }

    public static List<Integer> readChunkList(DataInputStream input) throws Exception {
        int count = input.readInt();
        if (count < 0) {
            throw new Exception("Invalid chunk list size: " + count);
        }
        List<Integer> ids = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            ids.add(input.readInt());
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
