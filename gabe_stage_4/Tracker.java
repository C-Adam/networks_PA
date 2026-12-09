import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

/** Stage 4: tracker seeds five peers with distinct 10 KiB file chunks. */
public class Tracker {
    private static final int CHUNK_SIZE = 10 * 1024;
    private static final int PEERS = 5;
    private static final Path SHARED = Path.of("shared").toAbsolutePath().normalize();

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java Tracker <filename> [port, default 12000]");
            return;
        }
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 12000;
        String name = args[0];
        if (!Path.of(name).getFileName().toString().equals(name)) throw new IllegalArgumentException("Use a filename, not a path");
        Path source = SHARED.resolve(name);
        if (!Files.isRegularFile(source)) throw new FileNotFoundException(source.toString());
        long size = Files.size(source);
        int total = Math.toIntExact((size + CHUNK_SIZE - 1) / CHUNK_SIZE);
        if (total < 250) throw new IllegalArgumentException("File needs >=250 chunks of 10 KiB (at least 2,549,761 bytes). Found " + total);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(source)));
        List<Integer> shuffled = new ArrayList<>();
        for (int i = 0; i < total; i++) shuffled.add(i);
        Collections.shuffle(shuffled, new Random());
        Map<Integer, List<Integer>> allocation = new HashMap<>();
        for (int peer = 0; peer < PEERS; peer++) allocation.put(peer, new ArrayList<>());
        for (int n = 0; n < shuffled.size(); n++) allocation.get(n % PEERS).add(shuffled.get(n));
        ExecutorService workers = Executors.newCachedThreadPool();
        Set<Integer> registered = ConcurrentHashMap.newKeySet();
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.printf("Tracker listening on %d | %s | %d chunks (10 KiB) | SHA-256 %s%n", port, name, total, hash);
            while (true) {
                Socket socket = server.accept();
                workers.submit(() -> {
                    try (socket) { seedPeer(socket, name, source, total, size, hash, allocation, registered); }
                    catch (Exception e) { System.err.println("Tracker session: " + e.getMessage()); }
                });
            }
        } finally { workers.shutdownNow(); }
    }

    private static void seedPeer(Socket socket, String name, Path source, int total, long fileSize, String hash,
                                 Map<Integer, List<Integer>> allocation, Set<Integer> registered) throws IOException {
        socket.setSoTimeout(60000);
        DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        Protocol.require(in.readUTF(), "rdy");
        out.writeUTF("rdy"); out.flush();
        String requested = in.readUTF();
        if (!name.equals(requested)) { out.writeUTF("NOT_FOUND"); out.flush(); return; }
        out.writeUTF(name); out.flush();
        int peerId = Integer.parseInt(in.readUTF());
        if (peerId < 0 || peerId >= 5 || !registered.add(peerId)) {
            out.writeUTF("ERROR: invalid or duplicate peer id"); out.flush(); return;
        }
        try {
            List<Integer> ids = new ArrayList<>(allocation.get(peerId));
            Collections.shuffle(ids);
            // Extension to Stage 3: metadata for the complete original file.
            out.writeUTF(Integer.toString(ids.size()));
            out.writeUTF(Integer.toString(total));
            out.writeUTF(Long.toString(fileSize));
            out.writeUTF(hash);
            out.flush();
            Protocol.require(in.readUTF(), "rdyD");
            try (RandomAccessFile file = new RandomAccessFile(source.toFile(), "r")) {
                for (int i = 0; i < ids.size(); i++) {
                    int id = ids.get(i);
                    int length = (int) Math.min(CHUNK_SIZE, fileSize - (long) id * CHUNK_SIZE);
                    byte[] data = new byte[length];
                    file.seek((long) id * CHUNK_SIZE);
                    file.readFully(data);
                    out.writeUTF(Integer.toString(id));
                    out.writeUTF(Integer.toString(length));
                    out.write(data); out.flush();
                    Protocol.require(in.readUTF(), i + 1 == ids.size() ? "close" : "next");
                }
            }
            System.out.printf("Seeded peer %d: %d chunks%n", peerId, ids.size());
        } finally { registered.remove(peerId); }
    }
}
