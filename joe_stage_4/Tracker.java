import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Tracker {
    static final int CHUNK_SIZE = 10 * 1024;
    static final int MIN_CHUNKS = 250;
    static final File CHUNK_DIR = new File("tracker_chunks");

    static File chunkFile(int id) { return new File(CHUNK_DIR, String.format("chunk_%06d.bin", id)); }

    static synchronized void log(String m) { System.out.println("[TRACKER] " + m); }

    public static void main(String[] args) throws IOException {
        if (args.length < 1) {
            System.out.println("Usage: java Tracker <file> [port=9000] [numPeers=5]");
            return;
        }
        File file = new File(args[0]);
        int port = (args.length > 1) ? Integer.parseInt(args[1]) : 9000;
        int numPeers = (args.length > 2) ? Integer.parseInt(args[2]) : 5;
        if (!file.isFile()) {
            System.out.println("File not found: " + file.getAbsolutePath());
            return;
        }

        CHUNK_DIR.mkdirs();
        File[] old = CHUNK_DIR.listFiles();
        if (old != null) for (File f : old) f.delete();
        int total = 0;
        try (FileInputStream fis = new FileInputStream(file)) {
            while (true) {
                byte[] data = fis.readNBytes(CHUNK_SIZE);
                if (data.length == 0) break;
                Files.write(chunkFile(total).toPath(), data);
                total++;
            }
        }
        if (total < MIN_CHUNKS) {
            System.out.println("File is only " + total + " chunks; it must be at least " + MIN_CHUNKS
                    + " chunks of 10KB (more than " + ((MIN_CHUNKS - 1) * CHUNK_SIZE) + " bytes).");
            return;
        }
        log("Split " + file.getName() + " (" + file.length() + " bytes) into " + total
                + " chunks of 10KB in " + CHUNK_DIR.getAbsolutePath());

        List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < total; i++) ids.add(i);
        Collections.shuffle(ids);
        List<List<Integer>> groups = new ArrayList<>();
        int base = total / numPeers, extra = total % numPeers, start = 0;
        for (int i = 0; i < numPeers; i++) {
            int size = base + (i < extra ? 1 : 0);
            groups.add(new ArrayList<>(ids.subList(start, start + size)));
            start += size;
        }
        StringBuilder sb = new StringBuilder();
        for (List<Integer> g : groups) sb.append(g.size()).append(" ");
        log("Chunks per peer: " + sb.toString().trim());

        final int totalChunks = total;
        final String fileName = file.getName();
        try (ServerSocket ss = new ServerSocket(port)) {
            log("Listening on port " + port + " for " + numPeers + " peers...");
            int peerNo = 0;
            while (true) {
                Socket s = ss.accept();
                final List<Integer> group = (peerNo < numPeers) ? groups.get(peerNo) : null;
                final int no = ++peerNo;
                new Thread(() -> servePeer(s, no, group, totalChunks, fileName)).start();
                log("Main thread: started a thread for peer #" + no + ", back to listening");
            }
        }
    }

    static void servePeer(Socket s, int no, List<Integer> group, int total, String fileName) {
        String tag = "(peer #" + no + ") ";
        try (Socket socket = s) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            log(tag + "Thread started for " + socket.getRemoteSocketAddress()
                    + ", assigned " + (group == null ? 0 : group.size()) + " chunks");

            expect(in, "rdy", tag);
            send(out, "rdy", tag);

            expect(in, "fName", tag);
            String peerId = Wire.readLine(in);
            log(tag + "Received: peer id " + peerId);
            if (group == null) {
                send(out, "error", tag);
                log(tag + "Rejected: tracker already has all its peers");
                return;
            }

            send(out, "fName", tag);
            send(out, fileName, tag);
            send(out, "chunks", tag);
            send(out, String.valueOf(total), tag);
            send(out, "assigned", tag);
            send(out, String.valueOf(group.size()), tag);
            log(tag + "Sent: " + group.size() + " (# of chunks for this peer), " + total + " (total chunks)");

            expect(in, "rdyD", tag);

            List<Integer> order = new ArrayList<>(group);
            Collections.shuffle(order);
            for (int k = 0; k < order.size(); k++) {
                int cid = order.get(k);
                byte[] data = Files.readAllBytes(chunkFile(cid).toPath());
                Wire.writeLine(out, String.valueOf(cid));
                log(tag + "Sent: chunk index " + cid);
                Wire.writeLine(out, String.valueOf(data.length));
                log(tag + "Sent: chunk size " + data.length);
                out.write(data);
                out.flush();
                log(tag + "Sent: chunk " + cid + " (" + data.length + " bytes) [" + (k + 1) + "/" + order.size() + "]");
                expect(in, (k < order.size() - 1) ? "next" : "close", tag);
            }
            log(tag + "Peer sent \"close\" - closing connection");
        } catch (IOException e) {
            log(tag + "Error: " + e.getMessage());
        }
    }

    static void send(DataOutputStream out, String msg, String tag) throws IOException {
        Wire.writeLine(out, msg);
        log(tag + "Sent: " + msg);
    }

    static void expect(DataInputStream in, String wanted, String tag) throws IOException {
        String msg = Wire.readLine(in);
        log(tag + "Received: " + msg);
        if (!msg.equals(wanted)) throw new IOException("expected \"" + wanted + "\" but got \"" + msg + "\"");
    }
}