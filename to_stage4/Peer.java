import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Peer: 1) downloads its share of chunks from the tracker (Stage 3 protocol),
 * 2) runs an upload thread (serves its upload neighbor) and a download thread
 * (pulls missing chunks from its download neighbor), 3) merges all chunks.
 *
 * Usage: java Peer <id> <trackerHost> <trackerPort> <myUploadPort> <downloadHost> <downloadPort> [peerFolder] [outputFolder]
 * Ring example (5 peers): peer i downloads from peer (i % 5) + 1.
 */
public class Peer {
    static final Object LOCK = new Object();
    static String id;
    static int total;
    static String fileName;
    static File dir, outDir;
    static volatile boolean neighborDone;
    static final Set<Integer> have = new TreeSet<>();   // guarded by LOCK

    public static void main(String[] args) throws Exception {
        if (args.length < 6) {
            System.err.println("Usage: java Peer <id> <trackerHost> <trackerPort> <myUploadPort> "
                    + "<downloadHost> <downloadPort> [peerFolder] [outputFolder]");
            return;
        }
        id = args[0];
        String trackerHost = args[1];
        int trackerPort = Integer.parseInt(args[2]);
        int listenPort = Integer.parseInt(args[3]);
        String downHost = args[4];
        int downPort = Integer.parseInt(args[5]);

        dir = new File(args.length > 6 ? args[6] : "peer_" + id);
        outDir = new File(args.length > 7 ? args[7] : "completed/peer_" + id);
        File[] old = chunkDir().listFiles();
        chunkDir().mkdirs();
        if (old != null) for (File f : old) f.delete();

        // Bind early so the neighbor's connection attempt queues instead of being refused.
        ServerSocket ss = new ServerSocket(listenPort);

        downloadFromTracker(trackerHost, trackerPort);

        Thread up = new Thread(() -> uploadLoop(ss), "upload");
        Thread down = new Thread(() -> downloadLoop(downHost, downPort), "download");
        up.start();
        down.start();

        down.join();          // all chunks present
        merge();
        up.join();            // keep serving until upload neighbor says "done"
        ss.close();
        log("Peer " + id + " finished.");
    }

    // ---------- logging / shared state helpers ----------
    static void log(String msg) {
        synchronized (System.out) { System.out.println("[Peer " + id + "] " + msg); }
    }

    static File chunkDir() { return new File(dir, "chunks"); }

    static File chunkFile(int c) { return new File(chunkDir(), String.format("chunk_%06d.bin", c)); }

    static List<Integer> snapshot() {
        synchronized (LOCK) { return new ArrayList<>(have); }
    }

    static int haveCount() {
        synchronized (LOCK) { return have.size(); }
    }

    static void saveChunk(int c, byte[] data) throws IOException {
        synchronized (LOCK) {
            Files.write(chunkFile(c).toPath(), data);
            have.add(c);
            writeSummary();
        }
    }

    // summary.txt lists the chunk IDs this peer holds (same layout every teammate uses)
    static void writeSummary() throws IOException {
        synchronized (LOCK) {
            String text = "Peer: " + id + "\n"
                    + "Total file chunks: " + total + "\n"
                    + "Chunks held (" + have.size() + "):\n"
                    + csv(have) + "\n";
            Files.write(new File(dir, "summary.txt").toPath(), text.getBytes(StandardCharsets.UTF_8));
        }
    }

    static String csv(Collection<Integer> ids) {
        StringBuilder sb = new StringBuilder();
        for (int x : ids) sb.append(sb.length() > 0 ? "," : "").append(x);
        return sb.toString();
    }

    // ---------- wire helpers: every control message is one "\n"-terminated text line ----------
    static void sendLine(OutputStream out, String s) throws IOException {
        out.write((s + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') if (b != '\r') buf.write(b);
        if (b == -1 && buf.size() == 0) throw new EOFException("Connection closed.");
        return new String(buf.toByteArray(), StandardCharsets.UTF_8);
    }

    static byte[] readBytes(InputStream in, int n) throws IOException {
        if (n < 0 || n > 10 * 1024) throw new IOException("Invalid chunk size " + n);
        byte[] data = new byte[n];
        new DataInputStream(in).readFully(data);
        return data;
    }

    static void expect(InputStream in, String want) throws IOException {
        String got = readLine(in);
        if (!got.equals(want)) throw new IOException("Protocol error: expected '" + want + "' got '" + got + "'");
    }

    // ---------- step 1: tracker ----------
    static void downloadFromTracker(String host, int port) throws IOException {
        try (Socket s = new Socket(host, port);
             InputStream in = new BufferedInputStream(s.getInputStream());
             OutputStream out = new BufferedOutputStream(s.getOutputStream())) {

            sendLine(out, "rdy");
            expect(in, "rdy");
            sendLine(out, "fName");
            sendLine(out, id);
            String reply = readLine(in);
            if (reply.equals("error")) throw new IOException("Tracker already has the requested number of peers.");
            if (!reply.equals("fName")) throw new IOException("Unexpected reply from tracker: " + reply);
            fileName = readLine(in);
            expect(in, "chunks");
            total = Integer.parseInt(readLine(in));
            expect(in, "assigned");
            int mine = Integer.parseInt(readLine(in));
            log("tracker: file '" + fileName + "', " + total + " chunks total, " + mine + " assigned to me");
            sendLine(out, "rdyD");

            for (int i = 0; i < mine; i++) {
                int c = Integer.parseInt(readLine(in));
                int size = Integer.parseInt(readLine(in));
                saveChunk(c, readBytes(in, size));
                log("Received tracker chunk " + c);
                sendLine(out, i == mine - 1 ? "close" : "next");
            }
        }
        writeSummary();
        log("Peer " + id + " has " + haveCount() + "/" + total + " chunks after tracker transfer.");
    }

    // ---------- step 5/6: upload side (server) ----------
    static void uploadLoop(ServerSocket ss) {
        while (!neighborDone) {
            try (Socket s = ss.accept();
                 InputStream in = new BufferedInputStream(s.getInputStream());
                 OutputStream out = new BufferedOutputStream(s.getOutputStream())) {

                log("upload neighbor connected from " + s.getRemoteSocketAddress());
                while (true) {
                    String cmd = readLine(in);
                    if (cmd.equals("rdy")) {
                        log("received rdy from upload neighbor");
                        sendLine(out, "rdy");
                    } else if (cmd.equals("chunkIDList")) {
                        log("Received chunk ID list request");
                        List<Integer> l = snapshot();
                        sendLine(out, "list");
                        sendLine(out, csv(l));
                        log("Sent chunk ID list (" + l.size() + " chunks)");
                    } else if (cmd.equals("rdyD")) {
                        log("upload neighbor is ready to download");
                    } else if (cmd.equals("index")) {
                        int c = Integer.parseInt(readLine(in));
                        log("Received request for chunk " + c);
                        if (!chunkFile(c).isFile()) { sendLine(out, "error"); continue; }
                        byte[] data = Files.readAllBytes(chunkFile(c).toPath());
                        sendLine(out, Integer.toString(data.length));
                        out.write(data);
                        out.flush();
                        log("Sent chunk " + c);
                    } else if (cmd.equals("done")) {
                        log("upload neighbor has all chunks");
                        neighborDone = true;
                        break;
                    } else if (cmd.equals("close")) {
                        log("upload neighbor closed connection");
                        break;
                    }
                }
            } catch (EOFException e) {
                log("upload neighbor disconnected");
            } catch (IOException e) {
                if (!ss.isClosed()) log("upload error: " + e.getMessage());
            }
        }
    }

    // ---------- step 5/6: download side (client) ----------
    static Socket connectWithRetry(String host, int port) throws InterruptedException {
        while (true) {
            try { return new Socket(host, port); }
            catch (IOException e) { Thread.sleep(500); }   // neighbor may not be up yet
        }
    }

    static void downloadLoop(String host, int port) {
        try (Socket s = connectWithRetry(host, port);
             InputStream in = new BufferedInputStream(s.getInputStream());
             OutputStream out = new BufferedOutputStream(s.getOutputStream())) {

            log("connected to download neighbor " + host + ":" + port);
            sendLine(out, "rdy");
            expect(in, "rdy");

            while (haveCount() < total) {
                sendLine(out, "chunkIDList");
                log("Sent chunk ID list request");
                expect(in, "list");
                String line = readLine(in);
                Set<Integer> theirs = new TreeSet<>();
                if (!line.isEmpty()) for (String p : line.split(",")) theirs.add(Integer.parseInt(p.trim()));
                log("Received chunk ID list (" + theirs.size() + " chunks)");

                List<Integer> missing;
                synchronized (LOCK) {
                    missing = new ArrayList<>(theirs);
                    missing.removeAll(have);
                }
                if (missing.isEmpty()) { Thread.sleep(300); continue; }   // neighbor has nothing new yet

                sendLine(out, "rdyD");
                for (int c : missing) {
                    sendLine(out, "index");
                    sendLine(out, Integer.toString(c));
                    log("Requested chunk " + c);
                    String sz = readLine(in);
                    if (sz.equals("error")) continue;
                    saveChunk(c, readBytes(in, Integer.parseInt(sz)));
                    log("Received chunk " + c + " (" + haveCount() + "/" + total + ")");
                }
            }
            sendLine(out, "done");
            log("have all " + total + " chunks; closed connection to download neighbor");
        } catch (Exception e) {
            log("download error: " + e);
        }
    }

    // ---------- step 7: merge ----------
    static void merge() throws IOException {
        outDir.mkdirs();
        File outFile = new File(outDir, fileName);
        try (OutputStream out = new BufferedOutputStream(new FileOutputStream(outFile))) {
            for (int i = 0; i < total; i++) out.write(Files.readAllBytes(chunkFile(i).toPath()));
        }
        log("Reassembled complete file at " + outFile.getPath());
    }
}
