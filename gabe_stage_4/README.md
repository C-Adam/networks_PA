# Stage 4: tracker and five-peer ring (Gabe)

This folder is self-contained: it has everything needed to run the tracker or a
peer. The files are Protocol.java (line I/O + chunk/summary helpers), Tracker.java (thread pool), Peer.java (one thread per upload session).

The tracker splits the source file into separate 10 KB chunk files (at least 250
chunks), waits for five peers, and gives each peer a random, nearly equal share.
Each peer stores its chunks plus a `summary.txt`, then runs an upload thread
(serves its upload neighbor) and a download thread (pulls missing chunks from its
download neighbor) until it can reassemble the whole file. Peers print their
activity (chunks sent/received, chunk ID lists sent/received, chunk requests
sent/received) to the console.

All six teammates' folders speak the same line-based protocol (Stage 3 for
peer-to-tracker, the DPeer/UPeer diagram for peer-to-peer) and use the same
command-line arguments, so **any folder can be the tracker and any mix of folders
can be the peers.**

Only the JDK (Java 17 or newer) is required. Compile from inside this folder:

```sh
javac *.java
```

## Start the tracker

The original file only needs to be on the tracker computer. It must make at least
250 chunks (2,550,000 bytes or more); the included `stage4_test_source.txt` is large enough.

```sh
java Tracker ./stage4_test_source.txt 9000 5
```

Arguments: source file, TCP listening port (default `9000`), number of peers to
wait for (default `5`). The tracker listens on all network interfaces and writes
its chunk files to `tracker_chunks/`.

## Start five peers, one at a time

All six processes on one computer (use a separate terminal for each; the
peers wait at the tracker until all five have connected):

```sh
java Peer 1 127.0.0.1 9000 9101 127.0.0.1 9102
java Peer 2 127.0.0.1 9000 9102 127.0.0.1 9103
java Peer 3 127.0.0.1 9000 9103 127.0.0.1 9104
java Peer 4 127.0.0.1 9000 9104 127.0.0.1 9105
java Peer 5 127.0.0.1 9000 9105 127.0.0.1 9101
```

The peer arguments are:

1. Peer ID, unique from `1` to `5`.
2. Tracker computer's IP address.
3. Tracker's TCP port (must match the tracker).
4. This peer's upload port, where it listens for its upload neighbor.
5. Download neighbor's IP address (the next peer in the ring).
6. Download neighbor's upload port.
7. Optional local folder for this peer's chunks and `summary.txt` (default `peer_<id>`).
8. Optional local folder for the reassembled file (default `completed/peer_<id>`).

## Running as a group (1 tracker + 5 peers on different computers)

Everyone must be on the same network and run `javac *.java` first. Find your IP:
macOS `ipconfig getifaddr en0`, Windows `ipconfig` (IPv4 Address). Agree on who
is the tracker and who is Peer 1-5, then share the IPs. Never use `127.0.0.1`
between different computers.

The tracker person runs:

```sh
java Tracker ./stage4_test_source.txt 9000 5
```

Each peer person runs their own line (use the real IPs; the last two arguments
are the IP and upload port of the **next** peer in the ring 1 -> 2 -> 3 -> 4 -> 5 -> 1):

```sh
java Peer 1 TRACKER_IP 9000 9101 PEER2_IP 9102
java Peer 2 TRACKER_IP 9000 9102 PEER3_IP 9103
java Peer 3 TRACKER_IP 9000 9103 PEER4_IP 9104
java Peer 4 TRACKER_IP 9000 9104 PEER5_IP 9105
java Peer 5 TRACKER_IP 9000 9105 PEER1_IP 9101
```

Allow TCP port 9000 on the tracker computer and ports 9101-9105 on the peer
computers through the firewall. Some campus Wi-Fi networks block computers from
reaching each other; if peers cannot connect, use a phone hotspot or a router.

## What you should see

Each peer creates `peer_<id>/chunks/` (files named `chunk_000000.bin`, ...) and
`peer_<id>/summary.txt` (the chunk IDs it holds). Once it has every chunk it
writes the reassembled file to `completed/peer_<id>/stage4_test_source.txt` and prints
`Reassembled complete file at ...`. A peer exits after its upload neighbor tells
it `done`. Verify a peer's result against the source:

```sh
cmp stage4_test_source.txt completed/peer_1/stage4_test_source.txt
```

(No output means they match.)

## How this folder's code works

- This folder uses newer Java features (switch arrows, `Path.of`), so use Java 17
  or newer.
- `Protocol.java` has the text-line helpers (`send`, `line`, `require`), chunk
  file helpers (`store`, `owned`, `filename`), comma-list conversion, and
  `summary`.
- `Tracker.java` cuts the file into `tracker_chunks/chunk_XXXXXX.bin`, then hands
  each connection to a cached thread pool while the main thread keeps accepting.
  Each session registers a `Seat`. A `CountDownLatch` holds every session until the
  expected number of peers has joined, with no read timeout, and then the chunks
  are shuffled and dealt round-robin. The source can be given as a path or as a
  bare filename inside `./shared`.
- `Peer.java` runs its upload side as a daemon thread. Every incoming neighbor
  connection gets its own session thread, so a neighbor that reconnects is always
  served. The download thread reconnects automatically if the neighbor is not up
  yet or the connection drops. After the download finishes it keeps serving until
  its upload neighbor sends `done`, then exits.
- `shared/sample.bin` is Gabe's original test file. `stage4_test_source.txt` is the
  same kind of data and is the file the commands above use.
