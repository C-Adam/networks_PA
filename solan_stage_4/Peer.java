import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class Peer {
    private static class TransferInfo {
        final String fileName;
        final int totalChunks;

        TransferInfo(String fileName, int totalChunks) {
            this.fileName = fileName;
            this.totalChunks = totalChunks;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 6 || args.length > 8) {
            System.out.println("Usage: java Peer <peer-id> <tracker-ip> <tracker-port> "
                    + "<upload-port> <download-neighbor-ip> <download-neighbor-port> "
                    + "[peer-folder] [output-folder]");
            return;
        }

        String peerId = args[0];
        String trackerHost = args[1];
        int trackerPort = Integer.parseInt(args[2]);
        int uploadPort = Integer.parseInt(args[3]);
        String downloadHost = args[4];
        int downloadPort = Integer.parseInt(args[5]);
        File peerFolder = new File(args.length > 6 ? args[6] : "peer_" + peerId);
        File outputFolder = new File(args.length > 7 ? args[7] : "completed/peer_" + peerId);
        File chunkFolder = new File(peerFolder, "chunks");
        Files.createDirectories(chunkFolder.toPath());
        removeOldChunks(chunkFolder);

        TransferInfo info = receiveFromTracker(peerId, trackerHost, trackerPort,
                peerFolder, chunkFolder);
        UploadServer uploadServer = new UploadServer(uploadPort, chunkFolder);
        Thread uploadThread = new Thread(uploadServer, "peer-" + peerId + "-upload");
        uploadThread.start();

        Exception[] downloadError = new Exception[1];
        Thread downloadThread = new Thread(() -> {
            try {
                downloadAllChunks(peerId, downloadHost, downloadPort, chunkFolder,
                        peerFolder, outputFolder, info);
            } catch (Exception error) {
                downloadError[0] = error;
                System.out.println("Download failed: " + error.getMessage());
                uploadServer.stop();
            }
        }, "peer-" + peerId + "-download");
        downloadThread.start();
        downloadThread.join();
        uploadThread.join();
        if (downloadError[0] != null) {
            throw downloadError[0];
        }
        System.out.println("Peer " + peerId + " finished.");
    }

    private static void removeOldChunks(File chunkFolder) throws Exception {
        File[] files = chunkFolder.listFiles();
        if (files != null) {
            for (File file : files) {
                if (file.getName().startsWith("chunk_") && file.getName().endsWith(".bin")) {
                    Files.delete(file.toPath());
                }
            }
        }
    }

    private static TransferInfo receiveFromTracker(String peerId, String host, int port,
            File peerFolder, File chunkFolder) throws Exception {
        try (Socket connection = new Socket(host, port);
                DataInputStream input = new DataInputStream(connection.getInputStream());
                DataOutputStream output = new DataOutputStream(connection.getOutputStream())) {
            Protocol.writeLine(output, "rdy");
            if (!Protocol.readLine(input).equals("rdy")) {
                throw new Exception("Tracker did not accept the peer.");
            }

            Protocol.writeLine(output, "fName");
            Protocol.writeLine(output, peerId);
            String reply = Protocol.readLine(input);
            if (reply.equals("error")) {
                throw new Exception("Tracker already has the requested number of peers.");
            }
            if (!reply.equals("fName")) {
                throw new Exception("Tracker did not return a file name.");
            }
            String fileName = Protocol.readLine(input);
            if (!Protocol.readLine(input).equals("chunks")) {
                throw new Exception("Tracker did not send the total chunk count.");
            }
            int totalChunks = Integer.parseInt(Protocol.readLine(input));
            if (!Protocol.readLine(input).equals("assigned")) {
                throw new Exception("Tracker did not send the assigned chunk count.");
            }
            int assignedChunks = Integer.parseInt(Protocol.readLine(input));
            if (totalChunks < 1 || assignedChunks < 0 || assignedChunks > totalChunks) {
                throw new Exception("Tracker returned invalid chunk counts.");
            }
            Protocol.writeLine(output, "rdyD");

            for (int i = 0; i < assignedChunks; i++) {
                int chunkId = Integer.parseInt(Protocol.readLine(input));
                if (chunkId < 0 || chunkId >= totalChunks) {
                    throw new Exception("Tracker returned invalid chunk ID " + chunkId);
                }
                int size = Integer.parseInt(Protocol.readLine(input));
                Protocol.saveChunk(chunkFolder, chunkId, Protocol.readChunk(input, size));
                System.out.println("Received tracker chunk " + chunkId);
                if (i < assignedChunks - 1) {
                    Protocol.writeLine(output, "next");
                }
            }
            Protocol.writeLine(output, "close");
            Protocol.writeSummary(peerFolder, peerId, totalChunks, chunkFolder);
            System.out.println("Peer " + peerId + " has " + Protocol.getChunkIds(chunkFolder).size()
                    + "/" + totalChunks + " chunks after tracker transfer.");
            return new TransferInfo(fileName, totalChunks);
        }
    }

    private static class UploadServer implements Runnable {
        private final int port;
        private final File chunkFolder;
        private volatile ServerSocket server;
        private volatile boolean stopped;

        UploadServer(int port, File chunkFolder) {
            this.port = port;
            this.chunkFolder = chunkFolder;
        }

        public void run() {
            try (ServerSocket listener = new ServerSocket(port)) {
                server = listener;
                if (stopped) {
                    return;
                }
                System.out.println("Upload server listening on port " + port);
                while (!stopped) {
                    try (Socket connection = listener.accept()) {
                        if (serveNeighbor(connection)) {
                            return;
                        }
                    }
                }
            } catch (Exception error) {
                if (!stopped) {
                    System.out.println("Upload server stopped: " + error.getMessage());
                }
            }
        }

        void stop() {
            stopped = true;
            try {
                ServerSocket listener = server;
                if (listener != null) {
                    listener.close();
                }
            } catch (Exception ignored) {
            }
        }

        private boolean serveNeighbor(Socket connection) throws Exception {
            DataInputStream input = new DataInputStream(connection.getInputStream());
            DataOutputStream output = new DataOutputStream(connection.getOutputStream());
            if (!Protocol.readLine(input).equals("rdy")) {
                return false;
            }
            Protocol.writeLine(output, "rdy");
            System.out.println("Accepted upload neighbor " + connection.getInetAddress());

            while (true) {
                String command = Protocol.readLine(input);
                if (command.equals("chunkIDList")) {
                    System.out.println("Received chunk ID list request");
                    Protocol.sendChunkList(output, chunkFolder);
                } else if (command.equals("rdyD")) {
                    if (serveRequests(input, output)) {
                        return true;
                    }
                } else if (command.equals("done")) {
                    System.out.println("Upload neighbor has all chunks.");
                    return true;
                } else if (command.equals("close")) {
                    return false;
                } else {
                    throw new Exception("Unknown peer command: " + command);
                }
            }
        }

        private boolean serveRequests(DataInputStream input, DataOutputStream output)
                throws Exception {
            while (true) {
                String request = Protocol.readLine(input);
                if (request.equals("index")) {
                    int chunkId = Integer.parseInt(Protocol.readLine(input));
                    File chunkFile = Protocol.chunkFile(chunkFolder, chunkId);
                    System.out.println("Received request for chunk " + chunkId);
                    if (!chunkFile.isFile()) {
                        Protocol.writeLine(output, "error");
                    } else {
                        Protocol.writeChunk(output, chunkFolder, chunkId);
                    }
                } else if (request.equals("chunkIDList")) {
                    System.out.println("Received chunk ID list request");
                    Protocol.sendChunkList(output, chunkFolder);
                    return false;
                } else if (request.equals("done")) {
                    System.out.println("Upload neighbor has all chunks.");
                    return true;
                } else if (request.equals("close")) {
                    return false;
                } else {
                    throw new Exception("Unknown chunk request: " + request);
                }
            }
        }
    }

    private static void downloadAllChunks(String peerId, String host, int port,
            File chunkFolder, File peerFolder, File outputFolder, TransferInfo info)
            throws Exception {
        Socket connection = null;
        while (connection == null) {
            try {
                connection = new Socket(host, port);
            } catch (Exception error) {
                System.out.println("Waiting for download neighbor at " + host + ":" + port);
                Thread.sleep(500);
            }
        }

        try (Socket socket = connection;
                DataInputStream input = new DataInputStream(socket.getInputStream());
                DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {
            Protocol.writeLine(output, "rdy");
            if (!Protocol.readLine(input).equals("rdy")) {
                throw new Exception("Download neighbor did not accept the connection.");
            }

            List<Integer> neighborIds = requestChunkList(input, output);
            while (true) {
                Set<Integer> ownIds = new HashSet<>(Protocol.getChunkIds(chunkFolder));
                List<Integer> missingIds = new ArrayList<>();
                for (int id : neighborIds) {
                    if (!ownIds.contains(id)) {
                        missingIds.add(id);
                    }
                }

                Protocol.writeLine(output, "rdyD");
                if (!missingIds.isEmpty()) {
                    System.out.println("Requesting " + missingIds.size() + " missing chunks");
                }
                for (int chunkId : missingIds) {
                    Protocol.writeLine(output, "index");
                    Protocol.writeLine(output, Integer.toString(chunkId));
                    System.out.println("Requested chunk " + chunkId);
                    String sizeLine = Protocol.readLine(input);
                    if (sizeLine.equals("error")) {
                        continue;
                    }
                    Protocol.saveChunk(chunkFolder, chunkId,
                            Protocol.readChunk(input, Integer.parseInt(sizeLine)));
                    System.out.println("Received chunk " + chunkId);
                }

                Protocol.writeSummary(peerFolder, peerId, info.totalChunks, chunkFolder);
                if (hasAllChunks(chunkFolder, info.totalChunks)) {
                    File destination = new File(outputFolder, info.fileName);
                    Protocol.assembleFile(chunkFolder, info.totalChunks, destination);
                    System.out.println("Reassembled complete file at " + destination.getPath());
                    Protocol.writeLine(output, "done");
                    return;
                }

                Protocol.writeLine(output, "chunkIDList");
                System.out.println("Requested updated chunk ID list");
                neighborIds = Protocol.readChunkList(input);
                Thread.sleep(250);
            }
        }
    }

    private static List<Integer> requestChunkList(DataInputStream input,
            DataOutputStream output) throws Exception {
        Protocol.writeLine(output, "chunkIDList");
        System.out.println("Sent chunk ID list request");
        return Protocol.readChunkList(input);
    }

    private static boolean hasAllChunks(File chunkFolder, int totalChunks) {
        List<Integer> ids = Protocol.getChunkIds(chunkFolder);
        if (ids.size() != totalChunks) {
            return false;
        }
        for (int i = 0; i < totalChunks; i++) {
            if (ids.get(i) != i) {
                return false;
            }
        }
        return true;
    }
}
