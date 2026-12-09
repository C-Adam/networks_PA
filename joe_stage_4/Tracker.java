import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Tracker {
    static final int CHUNK_SIZE = 10 * 1024;
    static final int MIN_CHUNKS = 250;
    static final File CHUNK_DIR = new File("tracker_chunks");

    static synchronized void log(String m) { System.out.println("[TRACKER] " + m); }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.out.println("Usage: java Tracker <port> <file> [numPeers=5]");
            return;
        }
        int port = Integer.parseInt(args[0]);
        File file = new File(args[1]);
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
                Files.write(new File(CHUNK_DIR, "chunk_" + total).toPath(), data);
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
                List<Integer> group = groups.get(peerNo % numPeers);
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
                    + ", assigned " + group.size() + " chunks");

            expect(in, "rdy", tag);
            send(out, "rdy", tag);

            expect(in, "fName", tag);
            send(out, fileName, tag);

            expect(in, "# of chunks", tag);
            out.writeInt(group.size());
            out.writeInt(total);
            out.flush();
            log(tag + "Sent: " + group.size() + " (# of chunks for this peer), " + total + " (total chunks)");

            expect(in, "rdyD", tag);

            List<Integer> order = new ArrayList<>(group);
            Collections.shuffle(order);
            for (int k = 0; k < order.size(); k++) {
                int cid = order.get(k);
                byte[] data = Files.readAllBytes(new File(CHUNK_DIR, "chunk_" + cid).toPath());
                out.writeInt(cid);
                log(tag + "Sent: chunk index " + cid);
                out.writeInt(data.length);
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
        out.writeUTF(msg);
        out.flush();
        log(tag + "Sent: " + msg);
    }

    static void expect(DataInputStream in, String wanted, String tag) throws IOException {
        String msg = in.readUTF();
        log(tag + "Received: " + msg);
        if (!msg.equals(wanted)) throw new IOException("expected \"" + wanted + "\" but got \"" + msg + "\"");
    }
}