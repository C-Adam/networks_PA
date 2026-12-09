import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Peer {
    final String id;
    final int listenPort;
    final String trackerHost, nbrHost;
    final int trackerPort, nbrPort;
    final File dir, chunkDir, summary, outDir;
    final Set<Integer> have = new TreeSet<>();
    String fileName;
    int total;

    Peer(String[] a) {
        id = a[0];
        trackerHost = a[1];
        trackerPort = Integer.parseInt(a[2]);
        listenPort = Integer.parseInt(a[3]);
        nbrHost = a[4];
        nbrPort = Integer.parseInt(a[5]);
        dir = new File(a.length > 6 ? a[6] : "peer_" + id);          // separate directory per peer
        outDir = new File(a.length > 7 ? a[7] : "completed/peer_" + id);
        chunkDir = new File(dir, "chunks");
        summary = new File(dir, "summary.txt");
        chunkDir.mkdirs();
        File[] old = chunkDir.listFiles();
        if (old != null) for (File f : old) if (f.getName().startsWith("chunk_")) f.delete();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 6) {
            System.out.println("Usage: java Peer <peerId> <trackerHost> <trackerPort> <myUploadPort> "
                    + "<downloadNeighborHost> <downloadNeighborPort> [peerFolder] [outputFolder]");
            return;
        }
        new Peer(args).run();
    }

    void log(String m) {
        synchronized (System.out) { System.out.println("[PEER " + id + "] " + m); }
    }

    File chunkFile(int cid) { return new File(chunkDir, String.format("chunk_%06d.bin", cid)); }

    synchronized void saveChunk(int cid, byte[] data) throws IOException {
        Files.write(chunkFile(cid).toPath(), data);
        have.add(cid);
        writeSummary();
    }

    // summary file listing the IDs of the chunks the peer has
    synchronized void writeSummary() throws IOException {
        StringBuilder ids = new StringBuilder();
        for (int c : have) ids.append(ids.length() > 0 ? "," : "").append(c);
        try (PrintWriter pw = new PrintWriter(new FileWriter(summary))) {
            pw.println("Peer: " + id);
            pw.println("Total file chunks: " + total);
            pw.println("Chunks held (" + have.size() + "):");
            pw.println(ids);
        }
    }

    synchronized List<Integer> myIds() { return new ArrayList<>(have); }
    synchronized boolean haveAll() { return total > 0 && have.size() == total; }
    synchronized boolean has(int c) { return have.contains(c); }
    synchronized int count() { return have.size(); }

    void run() throws Exception {
        downloadFromTracker();
        Thread up = new Thread(() -> {
            try { uploadLoop(); } catch (IOException e) { log("[UPLOAD] Error: " + e.getMessage()); }
        });
        Thread down = new Thread(() -> {
            try { downloadLoop(); } catch (Exception e) { log("[DOWNLOAD] Error: " + e.getMessage()); }
        });
        up.start();
        down.start();
        down.join();
        up.join();
        log("Peer " + id + " finished.");
    }

    void downloadFromTracker() throws IOException {
        String t = "[TRACKER] ";
        try (Socket s = new Socket(trackerHost, trackerPort)) {
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = new BufferedOutputStream(s.getOutputStream());
            log(t + "Connected to tracker " + trackerHost + ":" + trackerPort);

            send(out, "rdy", t);
            expect(in, "rdy", t);

            send(out, "fName", t);
            send(out, id, t);                                   // tell the tracker who we are
            String reply = Wire.readLine(in);                   // tracker waits here until all peers joined
            if (reply.equals("error"))
                throw new IOException("Tracker already has the requested number of peers.");
            if (!reply.equals("fName")) throw new IOException("Unexpected response from tracker: " + reply);
            fileName = Wire.readLine(in);
            log(t + "Received: " + fileName + " (file name)");
            expect(in, "chunks", t);
            total = Integer.parseInt(Wire.readLine(in));
            expect(in, "assigned", t);
            int mine = Integer.parseInt(Wire.readLine(in));
            log(t + "Received: " + mine + " (# of chunks for me), " + total + " (total chunks in file)");

            send(out, "rdyD", t);
            for (int k = 0; k < mine; k++) {
                int cid = Integer.parseInt(Wire.readLine(in));
                log(t + "Received: chunk index " + cid);
                int size = Integer.parseInt(Wire.readLine(in));
                log(t + "Received: chunk size " + size);
                saveChunk(cid, Wire.readBytes(in, size));
                log("Received tracker chunk " + cid + " (" + size + " bytes) [" + (k + 1) + "/" + mine + "]");
                send(out, (k < mine - 1) ? "next" : "close", t);
            }
        }
        writeSummary();
        log(t + "Done with tracker. Have " + count() + " chunks; summary file at " + summary.getPath());
    }

    void uploadLoop() throws IOException {
        String u = "[UPLOAD] ";
        try (ServerSocket ss = new ServerSocket(listenPort)) {
            log(u + "Listening on port " + listenPort + " for upload neighbor");
            boolean finished = false;
            while (!finished) {
                try (Socket s = ss.accept()) {
                    InputStream in = new BufferedInputStream(s.getInputStream());
                    OutputStream out = new BufferedOutputStream(s.getOutputStream());
                    log(u + "Upload neighbor connected from " + s.getRemoteSocketAddress());
                    while (true) {
                        String msg = Wire.readLine(in);
                        if (msg.equals("rdy")) {
                            log(u + "Received: rdy");
                            send(out, "rdy", u);
                        } else if (msg.equals("chunkIDList")) {
                            log(u + "Received: request for my chunk ID list");
                            List<Integer> ids = myIds();
                            StringBuilder sb = new StringBuilder();
                            for (int c : ids) sb.append(sb.length() > 0 ? "," : "").append(c);
                            Wire.writeLine(out, "list");
                            Wire.writeLine(out, sb.toString());
                            log(u + "Sent: chunk ID list (" + ids.size() + " IDs) to upload neighbor");
                        } else if (msg.equals("rdyD")) {
                            log(u + "Received: rdyD (upload neighbor is ready to download)");
                        } else if (msg.equals("index")) {
                            int cid = Integer.parseInt(Wire.readLine(in));
                            log(u + "Received request for chunk " + cid);
                            if (!has(cid)) {
                                send(out, "error", u);
                                continue;
                            }
                            byte[] data = Files.readAllBytes(chunkFile(cid).toPath());
                            Wire.writeLine(out, String.valueOf(data.length));
                            out.write(data);
                            out.flush();
                            log(u + "Sent chunk " + cid + " (" + data.length + " bytes) to upload neighbor");
                        } else if (msg.equals("done")) {
                            log(u + "Received: done - upload neighbor has the whole file");
                            finished = true;
                            break;
                        } else if (msg.equals("close")) {
                            log(u + "Received: close");
                            break;
                        } else {
                            log(u + "Ignoring unknown message: " + msg);
                        }
                    }
                } catch (EOFException e) {
                    log(u + "Upload neighbor disconnected; waiting for it to reconnect");
                } catch (SocketException e) {
                    log(u + "Connection problem with upload neighbor (" + e.getMessage() + "); waiting for it to reconnect");
                }
            }
        }
    }

    void downloadLoop() throws Exception {
        String d = "[DOWNLOAD] ";
        Socket s = null;
        log(d + "Connecting to download neighbor " + nbrHost + ":" + nbrPort + " ...");
        while (s == null) {            // neighbor may not be up yet, keep trying
            try { s = new Socket(nbrHost, nbrPort); }
            catch (IOException e) { Thread.sleep(500); }
        }
        try (Socket sock = s) {
            InputStream in = new BufferedInputStream(sock.getInputStream());
            OutputStream out = new BufferedOutputStream(sock.getOutputStream());
            log(d + "Connected to download neighbor " + nbrHost + ":" + nbrPort);

            send(out, "rdy", d);
            expect(in, "rdy", d);

            while (!haveAll()) {
                send(out, "chunkIDList", d);
                log(d + "Requested chunk ID list from download neighbor");
                expect(in, "list", d);
                String line = Wire.readLine(in);
                List<Integer> theirs = new ArrayList<>();
                if (!line.isEmpty()) for (String p : line.split(",")) theirs.add(Integer.parseInt(p.trim()));
                List<Integer> missing = new ArrayList<>();
                for (int c : theirs) if (!has(c)) missing.add(c);
                log(d + "Received chunk ID list (" + theirs.size() + " IDs) from download neighbor; "
                        + missing.size() + " of them are missing here");

                if (missing.isEmpty()) {
                    log(d + "Download neighbor has nothing new yet; will ask again for an updated list");
                    Thread.sleep(500);
                    continue;
                }
                send(out, "rdyD", d);
                for (int cid : missing) {
                    send(out, "index", d);
                    send(out, String.valueOf(cid), d);
                    log(d + "Requested chunk " + cid + " from download neighbor");
                    String sz = Wire.readLine(in);
                    if (sz.equals("error")) {
                        log(d + "Neighbor does not have chunk " + cid + " yet");
                        continue;
                    }
                    saveChunk(cid, Wire.readBytes(in, Integer.parseInt(sz)));
                    log(d + "Received chunk " + cid + " (" + sz + " bytes) from download neighbor ["
                            + count() + "/" + total + "]");
                }
            }
            combine();
            send(out, "done", d);
        }
        log(d + "Have all " + total + " chunks - closed connection to download neighbor");
    }

    void combine() throws IOException {
        outDir.mkdirs();
        File outFile = new File(outDir, fileName);
        try (FileOutputStream fos = new FileOutputStream(outFile)) {
            for (int c = 0; c < total; c++) fos.write(Files.readAllBytes(chunkFile(c).toPath()));
        }
        log("Reassembled complete file at " + outFile.getPath() + " (" + outFile.length() + " bytes)");
    }

    void send(OutputStream out, String msg, String tag) throws IOException {
        Wire.writeLine(out, msg);
        log(tag + "Sent: " + msg);
    }

    void expect(InputStream in, String wanted, String tag) throws IOException {
        String msg = Wire.readLine(in);
        log(tag + "Received: " + msg);
        if (!msg.equals(wanted)) throw new IOException("expected \"" + wanted + "\" but got \"" + msg + "\"");
    }
}
