import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;

public class Tracker {
    private static final int DEFAULT_PORT = 9000;
    private static final int DEFAULT_PEER_COUNT = 5;
    private static final int MIN_FULL_CHUNKS = 250;

    /** One connected peer and the chunk ids the tracker decided to give it. */
    private static class PeerEntry {
        final String id;
        final Socket socket;
        final List<Integer> assigned = new ArrayList<>();

        PeerEntry(String id, Socket socket) {
            this.id = id;
            this.socket = socket;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java Tracker <source-file> [port] [number-of-peers]");
            return;
        }

        File source = new File(args[0]);
        int listenPort = (args.length > 1) ? Integer.parseInt(args[1]) : DEFAULT_PORT;
        int expectedPeers = (args.length > 2) ? Integer.parseInt(args[2]) : DEFAULT_PEER_COUNT;
        if (!source.isFile()) {
            throw new Exception("Source file not found: " + source);
        }
        if (expectedPeers < 2) {
            throw new Exception("At least two peers are required.");
        }

        File chunkDir = new File("tracker_chunks");
        int chunkTotal = cutSourceIntoChunks(source, chunkDir);
        if (chunkTotal < MIN_FULL_CHUNKS) {
            throw new Exception("The file must contain at least 250 full 10 KB chunks.");
        }
        System.out.println("Split " + source.getName() + " into " + chunkTotal + " chunks.");

        List<PeerEntry> roster = new ArrayList<>();
        CountDownLatch rosterFull = new CountDownLatch(1);

        try (ServerSocket listener = new ServerSocket(listenPort)) {
            System.out.println("Tracker listening on port " + listenPort);
            while (true) {
                final Socket incoming = listener.accept();
                new Thread(() -> registerPeer(incoming, source.getName(), chunkTotal,
                        expectedPeers, chunkDir, roster, rosterFull)).start();
            }
        }
    }

    private static int cutSourceIntoChunks(File source, File chunkDir) throws IOException {
        chunkDir.mkdirs();
        Protocol.deleteChunkFiles(chunkDir);

        int nextId = 0;
        try (FileInputStream reader = new FileInputStream(source)) {
            byte[] window = new byte[Protocol.CHUNK_SIZE];
            int got;
            while ((got = reader.read(window)) != -1) {
                try (FileOutputStream writer = new FileOutputStream(Protocol.chunkPath(chunkDir, nextId))) {
                    writer.write(window, 0, got);
                }
                nextId++;
            }
        }
        return nextId;
    }

    private static void registerPeer(Socket incoming, String sourceName, int chunkTotal,
            int expectedPeers, File chunkDir, List<PeerEntry> roster, CountDownLatch rosterFull) {
        try {
            DataInputStream in = new DataInputStream(incoming.getInputStream());
            DataOutputStream out = new DataOutputStream(incoming.getOutputStream());

            if (!"rdy".equals(Protocol.nextLine(in))) {
                incoming.close();
                return;
            }
            Protocol.writeLine(out, "rdy");
            if (!"fName".equals(Protocol.nextLine(in))) {
                incoming.close();
                return;
            }
            String peerId = Protocol.nextLine(in);
            PeerEntry entry = new PeerEntry(peerId, incoming);

            synchronized (roster) {
                if (roster.size() >= expectedPeers) {
                    Protocol.writeLine(out, "error");
                    incoming.close();
                    return;
                }
                roster.add(entry);
                System.out.println("Peer " + peerId + " connected (" + roster.size() + "/" + expectedPeers + ")");

                if (roster.size() == expectedPeers) {
                    dealOutChunks(roster, chunkTotal);
                    rosterFull.countDown();
                }
            }

            rosterFull.await();
            deliverAssignment(entry, in, out, sourceName, chunkTotal, chunkDir);
        } catch (Exception problem) {
            System.out.println("Peer connection ended: " + problem.getMessage());
            try {
                incoming.close();
            } catch (IOException ignored) {
                // already closed
            }
        }
    }

    /** Shuffles all chunk ids and deals them to the peers round-robin. */
    private static void dealOutChunks(List<PeerEntry> roster, int chunkTotal) {
        List<Integer> deck = new ArrayList<>();
        for (int id = 0; id < chunkTotal; id++) {
            deck.add(id);
        }
        Collections.shuffle(deck);
        for (int position = 0; position < deck.size(); position++) {
            roster.get(position % roster.size()).assigned.add(deck.get(position));
        }
        for (PeerEntry entry : roster) {
            Collections.sort(entry.assigned);
        }
    }

    private static void deliverAssignment(PeerEntry entry, DataInputStream in, DataOutputStream out,
            String sourceName, int chunkTotal, File chunkDir) throws Exception {
        Protocol.writeLine(out, "fName");
        Protocol.writeLine(out, sourceName);
        Protocol.writeLine(out, "chunks");
        Protocol.writeLine(out, String.valueOf(chunkTotal));
        Protocol.writeLine(out, "assigned");
        Protocol.writeLine(out, String.valueOf(entry.assigned.size()));
        if (!"rdyD".equals(Protocol.nextLine(in))) {
            throw new Exception("Peer was not ready for its chunks.");
        }

        int last = entry.assigned.size() - 1;
        for (int slot = 0; slot <= last; slot++) {
            int chunkId = entry.assigned.get(slot);
            byte[] payload;
            try {
                payload = Protocol.loadChunk(chunkDir, chunkId);
            } catch (IOException problem) {
                throw new Exception("Could not read chunk " + chunkId);
            }

            Protocol.writeLine(out, String.valueOf(chunkId));
            Protocol.writeLine(out, String.valueOf(payload.length));
            out.write(payload);
            out.flush();
            System.out.println("Sent chunk " + chunkId + " to peer " + entry.id);
            if (slot < last && !"next".equals(Protocol.nextLine(in))) {
                throw new Exception("Peer did not request the next chunk.");
            }
        }

        if ("close".equals(Protocol.nextLine(in))) {
            System.out.println("Finished initial transfer to peer " + entry.id);
        }
        entry.socket.close();
    }
}
