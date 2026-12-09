import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.*;
import java.util.*;

/** Stage 4 peer: a concurrent chunk uploader and a downloader in a ring of five. */
public class Peer {
    private final int id, total;
    private final String fileName, expectedHash;
    private final long fileSize;
    private final Path pieces, home;
    private final int listenPort, nextPort;
    private final String nextHost;
    private volatile boolean completed;

    private Peer(int id, int total, String name, long size, String hash, Path home, String neighborHost, int basePort) {
        this.id=id; this.total=total; fileName=name; fileSize=size; expectedHash=hash;
        this.home=home; pieces=home.resolve("chunks"); nextHost=neighborHost;
        listenPort=basePort + id; nextPort=basePort + (id + 1) % 5;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("Usage: java Peer <id:0-4> <trackerHost> <filename> [nextPeerHost=127.0.0.1] [basePeerPort=13000] [trackerPort=12000]");
            return;
        }
        int id=Integer.parseInt(args[0]);
        if (id < 0 || id > 4) throw new IllegalArgumentException("Peer ID must be 0..4");
        String trackerHost=args[1], name=args[2];
        String nextHost=args.length>3 ? args[3] : "127.0.0.1";
        int basePort=args.length>4 ? Integer.parseInt(args[4]) : 13000;
        int trackerPort=args.length>5 ? Integer.parseInt(args[5]) : 12000;
        Path home=Path.of("peer-data", "peer-"+id);
        Path pieces=home.resolve("chunks");
        Files.createDirectories(pieces);
        int total; long size; String hash;
        try (Socket s=new Socket()) {
            s.connect(new InetSocketAddress(trackerHost, trackerPort), 8000);
            s.setSoTimeout(60000);
            DataInputStream in=new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream out=new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
            out.writeUTF("rdy"); out.flush(); Protocol.require(in.readUTF(), "rdy");
            out.writeUTF(name); out.flush(); Protocol.require(in.readUTF(), name);
            out.writeUTF(Integer.toString(id)); out.flush();
            String response=in.readUTF();
            if (response.startsWith("ERROR:")) throw new IOException(response);
            int assigned=Integer.parseInt(response);
            total=Integer.parseInt(in.readUTF());
            size=Long.parseLong(in.readUTF()); hash=in.readUTF();
            // Remove stale parts from previous runs; this is a fresh tracker distribution.
            try (DirectoryStream<Path> stream=Files.newDirectoryStream(pieces, "*.part")) {
                for (Path p : stream) Files.delete(p);
            }
            out.writeUTF("rdyD"); out.flush();
            for (int n=0; n<assigned; n++) {
                int chunkId=Integer.parseInt(in.readUTF());
                int length=Integer.parseInt(in.readUTF());
                if (chunkId<0 || chunkId>=total || length<0 || length>10240) throw new IOException("Bad tracker chunk metadata");
                byte[] bytes=new byte[length]; in.readFully(bytes);
                Protocol.store(pieces, chunkId, bytes);
                System.out.printf("Peer %d received tracker chunk %d (%d/%d)%n", id, chunkId, n+1, assigned);
                out.writeUTF(n+1==assigned ? "close" : "next"); out.flush();
            }
        }
        Protocol.summary(pieces,total);
        Peer peer=new Peer(id,total,name,size,hash,home,nextHost,basePort);
        Thread upload=new Thread(peer::uploadLoop, "peer-"+id+"-upload");
        Thread download=new Thread(peer::downloadLoop, "peer-"+id+"-download");
        upload.start(); download.start();
        download.join();
        System.out.printf("Peer %d finished downloading; upload server stays on port %d. Ctrl+C to stop.%n",id,peer.listenPort);
        upload.join();
    }

    private void uploadLoop() {
        try (ServerSocket listener=new ServerSocket(listenPort)) {
            System.out.printf("Peer %d uploader listening on %d%n",id,listenPort);
            while (true) {
                Socket connection=listener.accept();
                new Thread(() -> { try (connection) { serveNeighbor(connection); }
                    catch (IOException e) { System.out.printf("Peer %d upload session: %s%n",id,e.getMessage()); }
                }, "upload-session-"+id).start();
            }
        } catch (IOException e) { System.err.printf("Peer %d upload failed: %s%n",id,e.getMessage()); }
    }

    private void serveNeighbor(Socket socket) throws IOException {
        socket.setSoTimeout(20000);
        DataInputStream in=new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        DataOutputStream out=new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        Protocol.require(in.readUTF(), "rdy"); out.writeUTF("rdy"); out.flush();
        while (true) {
            String request=in.readUTF();
            if (request.equals("close")) return;
            Protocol.require(request,"chunkIDList");
            SortedSet<Integer> ids=Protocol.owned(pieces,total);
            out.writeInt(ids.size());
            for (int chunkId:ids) out.writeInt(chunkId);
            out.flush();
            System.out.printf("Peer %d sent chunk ID list (%d IDs)%n",id,ids.size());
            Protocol.require(in.readUTF(),"rdyD");
            int n=in.readInt();
            for(int i=0;i<n;i++) {
                int chunkId=in.readInt();
                System.out.printf("Peer %d received request for chunk %d%n",id,chunkId);
                Path part=pieces.resolve(Protocol.filename(chunkId));
                if (chunkId<0 || chunkId>=total || !Files.isRegularFile(part)) { out.writeInt(-1); out.flush(); continue; }
                byte[] data=Files.readAllBytes(part);
                out.writeInt(data.length); out.write(data); out.flush();
                System.out.printf("Peer %d sent chunk %d%n",id,chunkId);
            }
        }
    }

    private void downloadLoop() {
        while (!completed) {
            try (Socket s=new Socket()) {
                s.connect(new InetSocketAddress(nextHost,nextPort),2000);
                s.setSoTimeout(20000);
                DataInputStream in=new DataInputStream(new BufferedInputStream(s.getInputStream()));
                DataOutputStream out=new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                out.writeUTF("rdy"); out.flush(); Protocol.require(in.readUTF(),"rdy");
                while (!completed) {
                    out.writeUTF("chunkIDList"); out.flush();
                    int count=in.readInt();
                    if (count<0 || count>total) throw new IOException("Bad ID list length");
                    Set<Integer> neighbors=new HashSet<>();
                    for(int i=0;i<count;i++) neighbors.add(in.readInt());
                    System.out.printf("Peer %d received chunk ID list (%d IDs) from neighbor %d%n",id,count,(id+1)%5);
                    Set<Integer> mine=Protocol.owned(pieces,total);
                    List<Integer> missing=new ArrayList<>();
                    for(int chunkId:neighbors) if(!mine.contains(chunkId)) missing.add(chunkId);
                    Collections.sort(missing);
                    out.writeUTF("rdyD"); out.writeInt(missing.size());
                    for(int chunkId:missing) {out.writeInt(chunkId);System.out.printf("Peer %d requested chunk %d%n",id,chunkId);}
                    out.flush();
                    for(int chunkId:missing) {
                        int length=in.readInt();
                        if(length<0) continue;
                        if(length>10240) throw new IOException("Bad chunk size");
                        byte[] bytes=new byte[length]; in.readFully(bytes);
                        Protocol.store(pieces,chunkId,bytes);
                        System.out.printf("Peer %d received chunk %d%n",id,chunkId);
                    }
                    Protocol.summary(pieces,total);
                    if (Protocol.owned(pieces,total).size()==total) {
                        buildFile(); completed=true;
                    } else {
                        Thread.sleep(500);
                    }
                }
                out.writeUTF("close"); out.flush();
            } catch (Exception e) {
                if(!completed) System.out.printf("Peer %d waiting for neighbor %d (%s)%n",id,(id+1)%5,e.getMessage());
                try {Thread.sleep(1000);} catch(InterruptedException ignored) {return;}
            }
        }
    }

    private void buildFile() throws Exception {
        Path output=home.resolve(fileName);
        try(OutputStream stream=Files.newOutputStream(output)) {
            for(int n=0;n<total;n++) Files.copy(pieces.resolve(Protocol.filename(n)),stream);
        }
        if(Files.size(output)!=fileSize) throw new IOException("Rebuilt file has wrong size");
        String actual=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(output)));
        if(!actual.equalsIgnoreCase(expectedHash)) throw new IOException("SHA-256 mismatch!");
        System.out.printf("PEER %d COMPLETE: %s | %d/%d chunks | SHA-256 MATCH%n",id,output,total,total);
    }
}
