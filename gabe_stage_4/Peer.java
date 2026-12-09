import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

/** Stage 4 peer: gets a share from the tracker, then runs an uploader thread and a downloader thread in a ring. */
public class Peer {
    private final String id;
    private final Path home, pieces, outDir;
    private final int listenPort, nextPort;
    private final String nextHost;
    private String fileName;
    private int total;
    private volatile boolean completed;
    private volatile boolean neighborDone;

    private Peer(String[] a) {
        id = a[0];
        listenPort = Integer.parseInt(a[3]);
        nextHost = a[4];
        nextPort = Integer.parseInt(a[5]);
        home = Path.of(a.length > 6 ? a[6] : "peer_" + id);
        pieces = home.resolve("chunks");
        outDir = Path.of(a.length > 7 ? a[7] : "completed/peer_" + id);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 6) {
            System.out.println("Usage: java Peer <peerId> <trackerHost> <trackerPort> <myUploadPort> "
                    + "<downloadNeighborHost> <downloadNeighborPort> [peerFolder] [outputFolder]");
            return;
        }
        Peer peer = new Peer(args);
        peer.fromTracker(args[1], Integer.parseInt(args[2]));
        Thread upload = new Thread(peer::uploadLoop, "peer-" + peer.id + "-upload");
        Thread download = new Thread(peer::downloadLoop, "peer-" + peer.id + "-download");
        upload.setDaemon(true);
        upload.start();
        download.start();
        download.join();
        // keep serving our upload neighbor until it says it has everything
        while (!peer.neighborDone) Thread.sleep(200);
        System.out.printf("Peer %s finished.%n", peer.id);
        System.exit(0);
    }

    // ------------------------------------------------------------ tracker
    private void fromTracker(String host, int port) throws Exception {
        Files.createDirectories(pieces);
        try (DirectoryStream<Path> old = Files.newDirectoryStream(pieces, "chunk_*.bin")) {
            for (Path p : old) Files.delete(p);
        }
        try (Socket s = new Socket(host, port)) {                // no read timeout: tracker waits for every peer
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = new BufferedOutputStream(s.getOutputStream());
            Protocol.send(out, "rdy");
            Protocol.require(Protocol.line(in), "rdy");
            Protocol.send(out, "fName");
            Protocol.send(out, id);
            String reply = Protocol.line(in);
            if (reply.equals("error")) throw new IOException("Tracker already has all of its peers.");
            Protocol.require(reply, "fName");
            fileName = Protocol.line(in);
            Protocol.require(Protocol.line(in), "chunks");
            total = Integer.parseInt(Protocol.line(in));
            Protocol.require(Protocol.line(in), "assigned");
            int assigned = Integer.parseInt(Protocol.line(in));
            Protocol.send(out, "rdyD");
            for (int n = 0; n < assigned; n++) {
                int chunkId = Integer.parseInt(Protocol.line(in));
                int length = Integer.parseInt(Protocol.line(in));
                if (chunkId < 0 || chunkId >= total) throw new IOException("Bad chunk id " + chunkId);
                Protocol.store(pieces, chunkId, Protocol.bytes(in, length));
                System.out.printf("Received tracker chunk %d (%d/%d)%n", chunkId, n + 1, assigned);
                Protocol.send(out, n + 1 == assigned ? "close" : "next");
            }
        }
        Protocol.summary(home, pieces, id, total);
        System.out.printf("Peer %s has %d/%d chunks after tracker transfer.%n",
                id, Protocol.owned(pieces, total).size(), total);
    }

    // ------------------------------------------------------------ upload side (server)
    private void uploadLoop() {
        try (ServerSocket listener = new ServerSocket(listenPort)) {
            System.out.printf("Upload server listening on port %d%n", listenPort);
            while (true) {
                Socket connection = listener.accept();
                new Thread(() -> {
                    try (connection) { serveNeighbor(connection); }
                    catch (IOException e) { System.out.println("Upload neighbor disconnected: " + e.getMessage()); }
                }, "upload-session-" + id).start();
            }
        } catch (IOException e) { System.err.println("Upload server stopped: " + e.getMessage()); }
    }

    private void serveNeighbor(Socket socket) throws IOException {
        InputStream in = new BufferedInputStream(socket.getInputStream());
        OutputStream out = new BufferedOutputStream(socket.getOutputStream());
        Protocol.require(Protocol.line(in), "rdy");
        Protocol.send(out, "rdy");
        System.out.println("Accepted upload neighbor " + socket.getInetAddress());
        while (true) {
            String command = Protocol.line(in);
            switch (command) {
                case "chunkIDList" -> {
                    System.out.println("Received chunk ID list request");
                    SortedSet<Integer> ids = Protocol.owned(pieces, total);
                    Protocol.send(out, "list");
                    Protocol.send(out, Protocol.csv(ids));
                    System.out.printf("Sent chunk ID list (%d chunks)%n", ids.size());
                }
                case "rdyD" -> { }                              // neighbor is about to request chunks
                case "index" -> {
                    int chunkId = Integer.parseInt(Protocol.line(in));
                    System.out.printf("Received request for chunk %d%n", chunkId);
                    Path part = pieces.resolve(Protocol.filename(chunkId));
                    if (chunkId < 0 || chunkId >= total || !Files.isRegularFile(part)) {
                        Protocol.send(out, "error");
                        continue;
                    }
                    byte[] data = Files.readAllBytes(part);
                    Protocol.send(out, Integer.toString(data.length));
                    out.write(data);
                    out.flush();
                    System.out.printf("Sent chunk %d%n", chunkId);
                }
                case "done" -> { System.out.println("Upload neighbor has all chunks."); neighborDone = true; return; }
                case "close" -> { return; }
                default -> throw new IOException("Unknown peer command: " + command);
            }
        }
    }

    // ------------------------------------------------------------ download side (client)
    private void downloadLoop() {
        while (!completed) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(nextHost, nextPort), 3000);
                InputStream in = new BufferedInputStream(s.getInputStream());
                OutputStream out = new BufferedOutputStream(s.getOutputStream());
                Protocol.send(out, "rdy");
                Protocol.require(Protocol.line(in), "rdy");
                while (!completed) {
                    Protocol.send(out, "chunkIDList");
                    System.out.println("Sent chunk ID list request");
                    Protocol.require(Protocol.line(in), "list");
                    List<Integer> theirs = Protocol.parseCsv(Protocol.line(in));
                    System.out.printf("Received chunk ID list (%d chunks)%n", theirs.size());
                    Set<Integer> mine = Protocol.owned(pieces, total);
                    List<Integer> missing = new ArrayList<>();
                    for (int chunkId : theirs) if (!mine.contains(chunkId)) missing.add(chunkId);

                    Protocol.send(out, "rdyD");
                    for (int chunkId : missing) {
                        Protocol.send(out, "index");
                        Protocol.send(out, Integer.toString(chunkId));
                        System.out.printf("Requested chunk %d%n", chunkId);
                        String size = Protocol.line(in);
                        if (size.equals("error")) continue;
                        Protocol.store(pieces, chunkId, Protocol.bytes(in, Integer.parseInt(size)));
                        System.out.printf("Received chunk %d%n", chunkId);
                    }
                    Protocol.summary(home, pieces, id, total);
                    if (Protocol.owned(pieces, total).size() == total) {
                        assemble();
                        completed = true;
                        Protocol.send(out, "done");
                    } else {
                        Thread.sleep(500);                      // then ask for an updated chunk ID list
                    }
                }
            } catch (Exception e) {
                if (!completed) System.out.printf("Waiting for download neighbor %s:%d (%s)%n", nextHost, nextPort, e.getMessage());
                try { Thread.sleep(1000); } catch (InterruptedException ie) { return; }
            }
        }
    }

    private void assemble() throws IOException {
        Files.createDirectories(outDir);
        Path output = outDir.resolve(fileName);
        try (OutputStream stream = Files.newOutputStream(output)) {
            for (int n = 0; n < total; n++) Files.copy(pieces.resolve(Protocol.filename(n)), stream);
        }
        System.out.printf("Reassembled complete file at %s%n", output);
    }
}
