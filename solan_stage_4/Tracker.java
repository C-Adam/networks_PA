import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;

public class Tracker {
    private static class PeerRecord {
        final String peerId;
        final List<Integer> chunkIds = new ArrayList<>();

        PeerRecord(String peerId) {
            this.peerId = peerId;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 3) {
            System.out.println("Usage: java Tracker <source-file> [port] [peer-count]");
            return;
        }

        File sourceFile = new File(args[0]).getCanonicalFile();
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9000;
        int peerCount = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        if (peerCount < 2) {
            throw new IllegalArgumentException("The tracker needs at least two peers.");
        }
        if (!sourceFile.isFile()) {
            throw new Exception("Source file not found: " + sourceFile);
        }

        File chunkFolder = new File("tracker_chunks");
        int totalChunks = splitFile(sourceFile, chunkFolder);
        if (totalChunks < 250) {
            throw new Exception("The source file must contain at least 250 chunks of 10 KB.");
        }
        System.out.println("Saved " + totalChunks + " chunks in " + chunkFolder.getAbsolutePath());

        List<PeerRecord> peers = new ArrayList<>();
        CountDownLatch peersReady = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("Tracker listening on port " + port + "; waiting for "
                    + peerCount + " peers.");
            while (true) {
                Socket connection = server.accept();
                new Thread(() -> handlePeer(connection, sourceFile.getName(), totalChunks,
                        peerCount, chunkFolder, peers, peersReady), "tracker-peer").start();
            }
        }
    }

    private static int splitFile(File sourceFile, File chunkFolder) throws Exception {
        Files.createDirectories(chunkFolder.toPath());
        File[] oldChunks = chunkFolder.listFiles();
        if (oldChunks != null) {
            for (File file : oldChunks) {
                if (file.getName().startsWith("chunk_") && file.getName().endsWith(".bin")) {
                    Files.delete(file.toPath());
                }
            }
        }

        int chunkId = 0;
        byte[] buffer = new byte[Protocol.CHUNK_SIZE];
        try (FileInputStream input = new FileInputStream(sourceFile)) {
            int amount;
            while ((amount = input.read(buffer)) != -1) {
                Protocol.saveChunk(chunkFolder, chunkId++,
                        java.util.Arrays.copyOf(buffer, amount));
            }
        }
        return chunkId;
    }

    private static void handlePeer(Socket connection, String fileName, int totalChunks,
            int peerCount, File chunkFolder, List<PeerRecord> peers,
            CountDownLatch peersReady) {
        try (Socket socket = connection;
                DataInputStream input = new DataInputStream(socket.getInputStream());
                DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {
            if (!Protocol.readLine(input).equals("rdy")) {
                return;
            }
            Protocol.writeLine(output, "rdy");

            if (!Protocol.readLine(input).equals("fName")) {
                return;
            }
            String peerId = Protocol.readLine(input);

            PeerRecord peer;
            synchronized (peers) {
                if (peers.size() >= peerCount) {
                    Protocol.writeLine(output, "error");
                    return;
                }
                peer = new PeerRecord(peerId);
                peers.add(peer);
                System.out.println("Peer " + peerId + " connected (" + peers.size()
                        + "/" + peerCount + ")");
                if (peers.size() == peerCount) {
                    assignChunks(peers, totalChunks);
                    peersReady.countDown();
                }
            }

            peersReady.await();
            sendChunks(peer, input, output, fileName, totalChunks, chunkFolder);
        } catch (Exception error) {
            System.out.println("Peer connection ended: " + error.getMessage());
        }
    }

    private static void assignChunks(List<PeerRecord> peers, int totalChunks) {
        List<Integer> chunkIds = new ArrayList<>();
        for (int id = 0; id < totalChunks; id++) {
            chunkIds.add(id);
        }
        Collections.shuffle(chunkIds);
        for (int i = 0; i < chunkIds.size(); i++) {
            peers.get(i % peers.size()).chunkIds.add(chunkIds.get(i));
        }
        for (PeerRecord peer : peers) {
            Collections.sort(peer.chunkIds);
        }
    }

    private static void sendChunks(PeerRecord peer, DataInputStream input,
            DataOutputStream output, String fileName, int totalChunks, File chunkFolder)
            throws Exception {
        Protocol.writeLine(output, "fName");
        Protocol.writeLine(output, fileName);
        Protocol.writeLine(output, "chunks");
        Protocol.writeLine(output, Integer.toString(totalChunks));
        Protocol.writeLine(output, "assigned");
        Protocol.writeLine(output, Integer.toString(peer.chunkIds.size()));
        if (!Protocol.readLine(input).equals("rdyD")) {
            throw new Exception("Peer was not ready for its chunks.");
        }

        for (int i = 0; i < peer.chunkIds.size(); i++) {
            int chunkId = peer.chunkIds.get(i);
            Protocol.writeLine(output, Integer.toString(chunkId));
            Protocol.writeChunk(output, chunkFolder, chunkId);
            if (i < peer.chunkIds.size() - 1 && !Protocol.readLine(input).equals("next")) {
                throw new Exception("Peer did not request the next chunk.");
            }
        }
        if (!Protocol.readLine(input).equals("close")) {
            throw new Exception("Peer did not close the tracker transfer.");
        }
        System.out.println("Finished initial transfer to peer " + peer.peerId);
    }
}
