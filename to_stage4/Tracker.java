import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tracker: splits a file into 10KB chunks, listens on a TCP port, and for each
 * connecting peer starts a thread that sends that peer a (random, roughly equal)
 * share of the chunks using the Stage 3 protocol.
 *
 * Usage: java Tracker <filePath> [port=9000] [numPeers=5]
 */
public class Tracker {
    static final int CHUNK_SIZE = 10 * 1024;
    static final int MIN_CHUNKS = 250;

    static File chunkDir = new File("tracker_chunks");
    static String fileName;
    static int total;
    static int numPeers = 5;
    static List<Integer> shuffled = new ArrayList<>();
    static final AtomicInteger nextPeer = new AtomicInteger(0);

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: java Tracker <filePath> [port=9000] [numPeers=5]");
            return;
        }
        File src = new File(args[0]);
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9000;
        if (!src.isFile()) {
            System.err.println("File not found: " + src.getAbsolutePath());
            return;
        }
        if (args.length > 2) numPeers = Integer.parseInt(args[2]);

        splitFile(src);
        if (total < MIN_CHUNKS) {
            System.err.println("File only makes " + total + " chunks; the assignment requires at least " + MIN_CHUNKS);
            return;
        }

        // Shuffle once so the distribution is random; peer k gets positions where i % numPeers == k
        for (int i = 0; i < total; i++) shuffled.add(i);
        Collections.shuffle(shuffled);

        try (ServerSocket ss = new ServerSocket(port)) {
            System.out.println("Tracker listening on port " + port + " (" + total + " chunks of "
                    + CHUNK_SIZE + " bytes, file '" + fileName + "')");
            while (true) {
                Socket s = ss.accept();                       // main thread only accepts
                int k = nextPeer.getAndIncrement();               // slot >= numPeers means "too many peers"
                System.out.println("Peer connected from " + s.getRemoteSocketAddress() + " -> slot " + k);
                new Thread(() -> serve(s, k), "peer-handler-" + k).start();
            }
        }
    }

    static File chunkFile(int id) { return new File(chunkDir, String.format("chunk_%06d.bin", id)); }

    static void splitFile(File src) throws IOException {
        chunkDir.mkdirs();
        fileName = src.getName();
        int n = 0;
        try (InputStream in = new BufferedInputStream(new FileInputStream(src))) {
            byte[] buf = new byte[CHUNK_SIZE];
            int len;
            while ((len = in.readNBytes(buf, 0, CHUNK_SIZE)) > 0) {
                try (FileOutputStream out = new FileOutputStream(chunkFile(n))) {
                    out.write(buf, 0, len);
                }
                n++;
            }
        }
        total = n;
    }

    // ---- wire helpers: every control message is one "\n"-terminated text line (Stage 3 style) ----
    static void sendLine(OutputStream out, String s) throws IOException {
        out.write((s + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8));
        out.flush();
    }

    static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') if (b != '\r') buf.write(b);
        if (b == -1 && buf.size() == 0) throw new EOFException("Connection closed.");
        return new String(buf.toByteArray(), java.nio.charset.StandardCharsets.UTF_8);
    }

    static void expect(InputStream in, String want) throws IOException {
        String got = readLine(in);
        if (!got.equals(want)) throw new IOException("Protocol error: expected '" + want + "' got '" + got + "'");
    }

    static void serve(Socket s, int slot) {
        try (s;
             InputStream in = new BufferedInputStream(s.getInputStream());
             OutputStream out = new BufferedOutputStream(s.getOutputStream())) {

            expect(in, "rdy");
            sendLine(out, "rdy");

            expect(in, "fName");
            String peerId = readLine(in);
            if (slot >= numPeers) {
                sendLine(out, "error");
                System.out.println("[slot " + slot + "] rejected peer " + peerId + ": tracker already has " + numPeers + " peers");
                return;
            }
            List<Integer> mine = new ArrayList<>();
            for (int i = slot; i < total; i += numPeers) mine.add(shuffled.get(i));

            sendLine(out, "fName");
            sendLine(out, fileName);
            sendLine(out, "chunks");
            sendLine(out, Integer.toString(total));        // total chunks in the whole file
            sendLine(out, "assigned");
            sendLine(out, Integer.toString(mine.size()));  // chunks this peer will receive
            System.out.println("[slot " + slot + "] peer " + peerId + " gets " + mine.size() + " of " + total + " chunks");

            expect(in, "rdyD");
            for (int n = 0; n < mine.size(); n++) {
                int id = mine.get(n);
                byte[] data = Files.readAllBytes(chunkFile(id).toPath());
                sendLine(out, Integer.toString(id));
                sendLine(out, Integer.toString(data.length));
                out.write(data);
                out.flush();
                System.out.println("[slot " + slot + "] sent chunk " + id);
                expect(in, n == mine.size() - 1 ? "close" : "next");
            }
            System.out.println("[slot " + slot + "] done, connection closed (" + mine.size() + " chunks)");
        } catch (IOException e) {
            System.err.println("[slot " + slot + "] error: " + e.getMessage());
        }
    }
}
