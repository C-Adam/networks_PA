import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class Peer {
    /** What the tracker tells us about the file being distributed. */
    private static class Manifest {
        final String fileName;
        final int chunkTotal;

        Manifest(String fileName, int chunkTotal) {
            this.fileName = fileName;
            this.chunkTotal = chunkTotal;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 6) {
            System.out.println("Usage: java Peer <peer-id> <tracker-ip> <tracker-port> "
                    + "<upload-port> <download-neighbor-ip> <download-neighbor-port> "
                    + "[peer-folder] [output-folder]");
            return;
        }

        String myId = args[0];
        String trackerAddress = args[1];
        int trackerPort = Integer.parseInt(args[2]);
        int servePort = Integer.parseInt(args[3]);
        String neighborAddress = args[4];
        int neighborPort = Integer.parseInt(args[5]);
        File peerDir = new File((args.length > 6) ? args[6] : "peer_" + myId);
        File finishedDir = new File((args.length > 7) ? args[7] : "completed/peer_" + myId);
        File chunkDir = new File(peerDir, "chunks");
        chunkDir.mkdirs();
        Protocol.deleteChunkFiles(chunkDir);

        Manifest manifest = fetchFromTracker(myId, trackerAddress, trackerPort, peerDir, chunkDir);

        UploadService uploader = new UploadService(servePort, chunkDir);
        Thread uploadThread = new Thread(uploader);
        uploadThread.start();

        Exception[] failure = new Exception[1];
        Thread downloadThread = new Thread(() -> {
            try {
                collectMissingChunks(myId, neighborAddress, neighborPort, chunkDir,
                        peerDir, finishedDir, manifest);
            } catch (Exception problem) {
                failure[0] = problem;
                System.out.println("Download failed: " + problem.getMessage());
                uploader.shutdown();
            }
        });
        downloadThread.start();
        downloadThread.join();
        uploadThread.join();
        if (failure[0] != null) {
            throw failure[0];
        }
        System.out.println("Peer " + myId + " finished.");
    }

    private static Manifest fetchFromTracker(String myId, String address, int port,
            File peerDir, File chunkDir) throws Exception {
        try (Socket socket = new Socket(address, port)) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());

            Protocol.writeLine(out, "rdy");
            if (!"rdy".equals(Protocol.nextLine(in))) {
                throw new Exception("Tracker did not accept the peer.");
            }
            Protocol.writeLine(out, "fName");
            Protocol.writeLine(out, myId);

            String reply = Protocol.nextLine(in);
            if ("error".equals(reply)) {
                throw new Exception("Tracker already has the requested number of peers.");
            }
            if (!"fName".equals(reply)) {
                throw new Exception("Unexpected response from tracker.");
            }
            String fileName = Protocol.nextLine(in);
            if (!"chunks".equals(Protocol.nextLine(in))) {
                throw new Exception("Tracker did not send the total chunk count.");
            }
            int chunkTotal = Integer.parseInt(Protocol.nextLine(in));
            if (!"assigned".equals(Protocol.nextLine(in))) {
                throw new Exception("Tracker did not send the assigned chunk count.");
            }
            int assignedCount = Integer.parseInt(Protocol.nextLine(in));
            Protocol.writeLine(out, "rdyD");

            for (int slot = 0; slot < assignedCount; slot++) {
                int chunkId = Integer.parseInt(Protocol.nextLine(in));
                int length = Integer.parseInt(Protocol.nextLine(in));
                Protocol.storeChunk(chunkDir, chunkId, Protocol.readBlock(in, length));
                System.out.println("Received tracker chunk " + chunkId);
                if (slot < assignedCount - 1) {
                    Protocol.writeLine(out, "next");
                }
            }
            Protocol.writeLine(out, "close");

            Protocol.saveSummary(peerDir, chunkDir, myId, chunkTotal);
            System.out.println("Peer " + myId + " has " + Protocol.listChunkIds(chunkDir).size()
                    + "/" + chunkTotal + " chunks after tracker transfer.");
            return new Manifest(fileName, chunkTotal);
        }
    }

    /** Listens for the upstream neighbor and hands out whichever chunks we hold. */
    private static class UploadService implements Runnable {
        private final int port;
        private final File chunkDir;
        private volatile ServerSocket listener;

        UploadService(int port, File chunkDir) {
            this.port = port;
            this.chunkDir = chunkDir;
        }

        @Override
        public void run() {
            try {
                listener = new ServerSocket(port);
                System.out.println("Upload server listening on port " + port);
                while (true) {
                    Socket neighbor = listener.accept();
                    if (talkToNeighbor(neighbor)) {
                        listener.close();
                        return;
                    }
                }
            } catch (Exception problem) {
                System.out.println("Upload server stopped: " + problem.getMessage());
            }
        }

        void shutdown() {
            try {
                ServerSocket current = listener;
                if (current != null) {
                    current.close();
                }
            } catch (IOException ignored) {
                // already closed
            }
        }

        /** Returns true once the neighbor reports it has every chunk. */
        private boolean talkToNeighbor(Socket neighbor) {
            try {
                DataInputStream in = new DataInputStream(neighbor.getInputStream());
                DataOutputStream out = new DataOutputStream(neighbor.getOutputStream());
                if (!"rdy".equals(Protocol.nextLine(in))) {
                    neighbor.close();
                    return false;
                }
                Protocol.writeLine(out, "rdy");
                System.out.println("Accepted upload neighbor " + neighbor.getInetAddress());

                while (true) {
                    String command = Protocol.nextLine(in);
                    switch (command) {
                        case "chunkIDList":
                            System.out.println("Received chunk ID list request");
                            replyWithChunkList(out);
                            break;
                        case "rdyD":
                            if (answerChunkRequests(in, out)) {
                                neighbor.close();
                                return true;
                            }
                            break;
                        case "done":
                            System.out.println("Upload neighbor has all chunks.");
                            neighbor.close();
                            return true;
                        case "close":
                            neighbor.close();
                            return false;
                        default:
                            throw new Exception("Unknown peer command: " + command);
                    }
                }
            } catch (Exception problem) {
                System.out.println("Upload neighbor disconnected: " + problem.getMessage());
                try {
                    neighbor.close();
                } catch (IOException ignored) {
                    // already closed
                }
                return false;
            }
        }

        private boolean answerChunkRequests(DataInputStream in, DataOutputStream out) throws Exception {
            while (true) {
                String request = Protocol.nextLine(in);
                switch (request) {
                    case "index": {
                        int chunkId = Integer.parseInt(Protocol.nextLine(in));
                        if (!Protocol.chunkPath(chunkDir, chunkId).isFile()) {
                            Protocol.writeLine(out, "error");
                            break;
                        }
                        byte[] payload;
                        try {
                            payload = Protocol.loadChunk(chunkDir, chunkId);
                        } catch (IOException problem) {
                            throw new Exception("Could not read chunk " + chunkId);
                        }
                        Protocol.writeLine(out, String.valueOf(payload.length));
                        out.write(payload);
                        out.flush();
                        System.out.println("Received request for chunk " + chunkId);
                        System.out.println("Sent chunk " + chunkId);
                        break;
                    }
                    case "chunkIDList":
                        System.out.println("Received chunk ID list request");
                        replyWithChunkList(out);
                        return false;
                    case "done":
                        System.out.println("Upload neighbor has all chunks.");
                        return true;
                    case "close":
                        return false;
                    default:
                        throw new Exception("Unknown chunk request: " + request);
                }
            }
        }

        private void replyWithChunkList(DataOutputStream out) throws IOException {
            List<Integer> held = Protocol.listChunkIds(chunkDir);
            Protocol.writeLine(out, "list");
            Protocol.writeLine(out, Protocol.joinIds(held));
            System.out.println("Sent chunk ID list (" + held.size() + " chunks)");
        }
    }

    /** Repeatedly asks the downstream neighbor for chunks we lack until we own them all. */
    private static void collectMissingChunks(String myId, String address, int port,
            File chunkDir, File peerDir, File finishedDir, Manifest manifest) throws Exception {
        Socket socket = null;
        while (socket == null) {
            try {
                socket = new Socket(address, port);
            } catch (IOException notUpYet) {
                System.out.println("Waiting for download neighbor at " + address + ":" + port);
                Thread.sleep(2000);
            }
        }

        try (Socket link = socket) {
            DataInputStream in = new DataInputStream(link.getInputStream());
            DataOutputStream out = new DataOutputStream(link.getOutputStream());

            Protocol.writeLine(out, "rdy");
            if (!"rdy".equals(Protocol.nextLine(in))) {
                throw new Exception("Download neighbor did not accept the connection.");
            }

            while (true) {
                Protocol.writeLine(out, "chunkIDList");
                System.out.println("Sent chunk ID list request");
                List<Integer> neighborHolds = readChunkList(in);

                Set<Integer> mine = new HashSet<>(Protocol.listChunkIds(chunkDir));
                List<Integer> toFetch = new ArrayList<>();
                for (int id : neighborHolds) {
                    if (!mine.contains(id)) {
                        toFetch.add(id);
                    }
                }

                Protocol.writeLine(out, "rdyD");
                if (!toFetch.isEmpty()) {
                    System.out.println("Requesting " + toFetch.size() + " missing chunks");
                }
                for (int chunkId : toFetch) {
                    Protocol.writeLine(out, "index");
                    Protocol.writeLine(out, String.valueOf(chunkId));
                    System.out.println("Requested chunk " + chunkId);
                    String sizeText = Protocol.nextLine(in);
                    if ("error".equals(sizeText)) {
                        continue;
                    }
                    byte[] payload = Protocol.readBlock(in, Integer.parseInt(sizeText));
                    Protocol.storeChunk(chunkDir, chunkId, payload);
                    System.out.println("Received chunk " + chunkId);
                }

                Protocol.saveSummary(peerDir, chunkDir, myId, manifest.chunkTotal);
                if (Protocol.hasEveryChunk(chunkDir, manifest.chunkTotal)) {
                    File result = new File(finishedDir, manifest.fileName);
                    if (Protocol.stitchFile(chunkDir, manifest.chunkTotal, result)) {
                        System.out.println("Reassembled complete file at " + result.getPath());
                    }
                    Protocol.writeLine(out, "done");
                    return;
                }

                Protocol.writeLine(out, "chunkIDList");
                System.out.println("Requested updated chunk ID list");
                readChunkList(in);
                Thread.sleep(1000);
            }
        }
    }

    private static List<Integer> readChunkList(DataInputStream in) throws Exception {
        if (!"list".equals(Protocol.nextLine(in))) {
            throw new Exception("Neighbor did not send a chunk ID list.");
        }
        List<Integer> ids = Protocol.splitIds(Protocol.nextLine(in));
        System.out.println("Received chunk ID list (" + ids.size() + " chunks)");
        return ids;
    }
}
