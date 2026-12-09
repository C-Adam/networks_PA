# CSCI 280/380 — Stage 4 (Java)

This project extends our Stage 3 `rdy` / `filename` / `rdyD` / `chunk index` / `chunk size` / `next` / `close` transfer into a tracker plus five peer processes.

## Requirements

- Java 17+ (`javac`, `java`)
- One source file in `shared/` large enough to yield **at least 250 chunks at 10 KiB each** (minimum 2,549,761 bytes)
- Five peer processes, IDs 0 through 4. Each peer has its own upload socket and download thread.

`Subnetting1.pdf` from the old Stage 3 test is too small for Stage 4; use `sample.bin` included with this project or another file over 2.5 MB.

## Quick local test

Open SIX terminal windows in the project folder. Compile once:

```sh
javac Protocol.java Tracker.java Peer.java
```

Terminal 1 (tracker):

```sh
java Tracker sample.bin
```

Terminals 2–6, run each once, in order:

```sh
java Peer 0 127.0.0.1 sample.bin
java Peer 1 127.0.0.1 sample.bin
java Peer 2 127.0.0.1 sample.bin
java Peer 3 127.0.0.1 sample.bin
java Peer 4 127.0.0.1 sample.bin
```

Only run **one peer per terminal** (not all five commands in one terminal). Peer uploads use ports 13000 through 13004. Each peer downloads from the next peer: `0 -> 1 -> 2 -> 3 -> 4 -> 0`.

Each peer eventually writes `peer-data/peer-N/sample.bin` after verifying SHA-256, and `peer-data/peer-N/chunks/summary.txt` lists its chunk IDs. The peers keep running to upload to neighbors; use Ctrl+C after all five say `SHA-256 MATCH`.

Verify manually on macOS:

```sh
shasum -a 256 shared/sample.bin peer-data/peer-*/sample.bin
```

## Protocol

**Tracker → peer (Stage 3 based):**
- `rdy` -> `rdy`
- filename -> filename
- peer ID as `writeUTF` -> assigned count as `writeUTF`; plus total chunk count, file byte count, SHA-256 as `writeUTF`
- `rdyD` -> for each seeded chunk: index as `writeUTF`, size as `writeUTF`, raw chunk bytes, then `next` (or `close` for last)

**Peer downloader → peer uploader (Stage 4, page 4):**
- `rdy` -> `rdy`
- `chunkIDList` -> list count as `writeInt`, then original chunk IDs as `writeInt`
- `rdyD` -> number of missing chunks as `writeInt`, then each missing chunk index as `writeInt`
- uploader responds to each index in order with byte length as `writeInt` and raw chunk bytes (`-1` if unavailable)
- repeat ID-list exchange to discover chunks the neighbor received from its own next peer
- `close` when done

This is a straightforward binary encoding of the assignment's message-flow diagrams. The tracker extends the Stage 3 handshake with original-file metadata and distinct peer allocations. The tracker handles each peer socket on its own executor thread; peer uploader and downloader run concurrently, with an upload thread servicing requests and a download thread polling its neighbor.

## Running across five laptops

Each peer host must permit inbound TCP port `13000 + peer ID`. On each peer, `nextPeerHost` must point to the host of the next peer (peer `i+1` modulo five). Example for peer 0:

```sh
java Peer 0 TRACKER_IP sample.bin PEER_1_IP
```

If using a different upload base port and tracker port:

```sh
java Peer 0 TRACKER_IP sample.bin PEER_1_IP 13000 12000
```

Campus Wi-Fi networks sometimes prevent direct peer-to-peer connections even if the tracker is reachable. Test on one laptop first.
