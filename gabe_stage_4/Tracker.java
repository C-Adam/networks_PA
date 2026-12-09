import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Stage 4 tracker: cuts the file into 10 KiB chunk files and seeds every peer with a distinct random share. */
public class Tracker {
    private static final Path CHUNKS = Path.of("tracker_chunks");

    /** One connected peer and the chunk IDs it will receive. */
    private static final class Seat {
        final String peerId;
        final List<Integer> ids = new ArrayList<>();
        Seat(String peerId) { this.peerId = peerId; }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java Tracker <file> [port=9000] [numPeers=5]");
            return;
        }
        Path source = Path.of(args[0]);
        if (!Files.isRegularFile(source) && Files.isRegularFile(Path.of("shared").resolve(args[0])))
            source = Path.of("shared").resolve(args[0]);       // allow a bare name from ./shared
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 9000;
        int peers = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        if (!Files.isRegularFile(source)) throw new FileNotFoundException(source.toString());
        if (peers < 2) throw new IllegalArgumentException("Need at least two peers.");

        final String name = source.getFileName().toString();
        final int total = cut(source);
        if (total < 250)
            throw new IllegalArgumentException("File needs at least 250 chunks of 10 KB; got " + total);
        System.out.printf("Split %s into %d chunks in %s%n", name, total, CHUNKS.toAbsolutePath());

        List<Seat> seats = new ArrayList<>();
        CountDownLatch full = new CountDownLatch(1);
        ExecutorService workers = Executors.newCachedThreadPool();
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.printf("Tracker listening on port %d, waiting for %d peers%n", port, peers);
            while (true) {                                      // main thread only accepts
                Socket socket = server.accept();
                workers.submit(() -> {
                    try (socket) { serve(socket, name, total, peers, seats, full); }
                    catch (Exception e) { System.err.println("Tracker session ended: " + e.getMessage()); }
                });
            }
        } finally { workers.shutdownNow(); }
    }

    /** Writes every 10 KiB chunk as its own file and returns the number of chunks. */
    private static int cut(Path source) throws IOException {
        Files.createDirectories(CHUNKS);
        try (DirectoryStream<Path> old = Files.newDirectoryStream(CHUNKS, "chunk_*.bin")) {
            for (Path p : old) Files.delete(p);
        }
        int n = 0;
        try (InputStream in = new BufferedInputStream(Files.newInputStream(source))) {
            byte[] piece;
            while ((piece = in.readNBytes(Protocol.CHUNK_SIZE)).length > 0) Protocol.store(CHUNKS, n++, piece);
        }
        return n;
    }

    private static void serve(Socket socket, String name, int total, int peers,
                              List<Seat> seats, CountDownLatch full) throws Exception {
        InputStream in = new BufferedInputStream(socket.getInputStream());
        OutputStream out = new BufferedOutputStream(socket.getOutputStream());
        Protocol.require(Protocol.line(in), "rdy");
        Protocol.send(out, "rdy");
        Protocol.require(Protocol.line(in), "fName");
        String peerId = Protocol.line(in);

        Seat seat = new Seat(peerId);
        synchronized (seats) {
            if (seats.size() >= peers) { Protocol.send(out, "error"); return; }
            seats.add(seat);
            System.out.printf("Peer %s connected (%d/%d)%n", peerId, seats.size(), peers);
            if (seats.size() == peers) {                        // last peer in: deal the chunks
                List<Integer> deck = new ArrayList<>();
                for (int i = 0; i < total; i++) deck.add(i);
                Collections.shuffle(deck, new Random());
                for (int i = 0; i < deck.size(); i++) seats.get(i % peers).ids.add(deck.get(i));
                for (Seat s : seats) Collections.sort(s.ids);
                full.countDown();
            }
        }
        full.await();                                           // wait (no timeout) for every peer to join

        Protocol.send(out, "fName");
        Protocol.send(out, name);
        Protocol.send(out, "chunks");
        Protocol.send(out, Integer.toString(total));
        Protocol.send(out, "assigned");
        Protocol.send(out, Integer.toString(seat.ids.size()));
        Protocol.require(Protocol.line(in), "rdyD");
        for (int i = 0; i < seat.ids.size(); i++) {
            int id = seat.ids.get(i);
            byte[] data = Files.readAllBytes(CHUNKS.resolve(Protocol.filename(id)));
            Protocol.send(out, Integer.toString(id));
            Protocol.send(out, Integer.toString(data.length));
            out.write(data);
            out.flush();
            System.out.printf("Sent chunk %d to peer %s%n", id, peerId);
            Protocol.require(Protocol.line(in), i + 1 == seat.ids.size() ? "close" : "next");
        }
        System.out.printf("Finished initial transfer to peer %s (%d chunks)%n", peerId, seat.ids.size());
    }
}
