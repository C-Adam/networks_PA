import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Peer {
    final String id;
    final int listenPort;
    final String trackerHost, nbrHost;
    final int trackerPort, nbrPort;
    final File dir, chunkDir, summary;
    final Set<Integer> have = new TreeSet<>();
    String fileName;
    int total;

    Peer(String[] a) {
        id = a[0];
        listenPort = Integer.parseInt(a[1]);
        trackerHost = a[2];
        trackerPort = Integer.parseInt(a[3]);
        nbrHost = a[4];
        nbrPort = Integer.parseInt(a[5]);
        dir = new File("peer" + id);                 // separate directory per peer
        chunkDir = new File(dir, "chunks");
        summary = new File(dir, "summary.txt");
        chunkDir.mkdirs();
        File[] old = chunkDir.listFiles();
        if (old != null) for (File f : old) f.delete();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 6) {
            System.out.println("Usage: java Peer <peerId> <myListenPort> <trackerHost> <trackerPort> "
                    + "<downloadNeighborHost> <downloadNeighborPort>");
            return;
        }
        new Peer(args).run();
    }

    void log(String m) {
        synchronized (System.out) { System.out.println("[PEER " + id + "] " + m); }
    }

    File chunkFile(int cid) { return new File(chunkDir, "chunk_" + cid); }

    synchronized void saveChunk(int cid, byte[] data) throws IOException {
        Files.write(chunkFile(cid).toPath(), data);
        have.add(cid);
        writeSummary();
    }

    // summary file listing the IDs of the chunks peer has
    synchronized void writeSummary() throws IOException {
        try (PrintWriter pw = new PrintWriter(new FileWriter(summary))) {
            pw.println("File: " + fileName);
            pw.println("Total chunks in file: " + total);
            pw.println("Chunks held: " + have.size());
            pw.println("Chunk IDs:");
            for (int c : have) pw.println(c);
        }
    }

    synchronized List<Integer> myIds() { return new ArrayList<>(have); }
    synchronized boolean haveAll() { return have.size() == total; }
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
        log("Finished. Exiting.");
    }

    void downloadFromTracker() throws IOException {
        String t = "[TRACKER] ";
        try (Socket s = new Socket(trackerHost, trackerPort)) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
            log(t + "Connected to tracker " + trackerHost + ":" + trackerPort);

            send(out, "rdy", t);
            expect(in, "rdy", t);

            send(out, "fName", t);
            fileName = in.readUTF();
            log(t + "Received: " + fileName + " (file name)");

            send(out, "# of chunks", t);
            int mine = in.readInt();
            total = in.readInt();
            log(t + "Received: " + mine + " (# of chunks for me), " + total + " (total chunks in file)");

            send(out, "rdyD", t);
            for (int k = 0; k < mine; k++) {
                int cid = in.readInt();
                log(t + "Received: chunk index " + cid);
                int size = in.readInt();
                log(t + "Received: chunk size " + size);
                byte[] data = new byte[size];
                in.readFully(data);
                saveChunk(cid, data);
                log(t + "Received: chunk " + cid + " (" + size + " bytes) from tracker [" + (k + 1) + "/" + mine + "]");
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
                    DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                    DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                    log(u + "Upload neighbor connected from " + s.getRemoteSocketAddress());
                    while (true) {
                        String msg = in.readUTF();
                        if (msg.equals("rdy")) {
                            log(u + "Received: rdy");
                            send(out, "rdy", u);
                        } else if (msg.equals("chunkIDList")) {
                            log(u + "Received: chunkIDList (request for my chunk ID list)");
                            List<Integer> ids = myIds();
                            out.writeInt(ids.size());
                            for (int c : ids) out.writeInt(c);
                            out.flush();
                            log(u + "Sent: chunk ID list (" + ids.size() + " IDs) to upload neighbor");
                        } else if (msg.equals("rdyD")) {
                            log(u + "Received: rdyD (upload neighbor is ready to download)");
                        } else if (msg.equals("close")) {
                            log(u + "Received: close - upload neighbor has the whole file");
                            finished = true;
                            break;
                        } else {
                            int cid = Integer.parseInt(msg);
                            log(u + "Received: chunk index " + cid + " (request for chunk " + cid + ")");
                            byte[] data = Files.readAllBytes(chunkFile(cid).toPath());
                            out.writeInt(data.length);
                            log(u + "Sent: chunk size " + data.length);
                            out.write(data);
                            out.flush();
                            log(u + "Sent: chunk " + cid + " (" + data.length + " bytes) to upload neighbor");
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
            DataInputStream in = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()));
            log(d + "Connected to download neighbor " + nbrHost + ":" + nbrPort);

            while (!haveAll()) {
                send(out, "rdy", d);
                expect(in, "rdy", d);

                send(out, "chunkIDList", d);
                log(d + "Requested chunk ID list from download neighbor");
                int n = in.readInt();
                List<Integer> missing = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    int c = in.readInt();
                    if (!has(c)) missing.add(c);
                }
                log(d + "Received: chunk ID list (" + n + " IDs) from download neighbor; "
                        + missing.size() + " of them are missing here");

                if (missing.isEmpty()) {
                    log(d + "Download neighbor has nothing new yet; will ask again for an updated list");
                    Thread.sleep(500);
                    continue;
                }
                send(out, "rdyD", d);
                for (int cid : missing) {
                    out.writeUTF(String.valueOf(cid));
                    out.flush();
                    log(d + "Sent: chunk index " + cid + " (requested chunk " + cid + " from download neighbor)");
                    int size = in.readInt();
                    log(d + "Received: chunk size " + size);
                    byte[] data = new byte[size];
                    in.readFully(data);
                    saveChunk(cid, data);
                    log(d + "Received: chunk " + cid + " (" + size + " bytes) from download neighbor ["
                            + count() + "/" + total + "]");
                }
            }
            send(out, "close", d);
        }
        log(d + "Have all " + total + " chunks - closed connection to download neighbor");
        combine();
    }

    void combine() throws IOException {
        File outFile = new File(dir, fileName);
        try (FileOutputStream fos = new FileOutputStream(outFile)) {
            for (int c = 0; c < total; c++) fos.write(Files.readAllBytes(chunkFile(c).toPath()));
        }
        log("All " + total + " chunks combined into " + outFile.getPath() + " (" + outFile.length() + " bytes)");
    }

    void send(DataOutputStream out, String msg, String tag) throws IOException {
        out.writeUTF(msg);
        out.flush();
        log(tag + "Sent: " + msg);
    }

    void expect(DataInputStream in, String wanted, String tag) throws IOException {
        String msg = in.readUTF();
        log(tag + "Received: " + msg);
        if (!msg.equals(wanted)) throw new IOException("expected \"" + wanted + "\" but got \"" + msg + "\"");
    }
}