Compile the Java files from this folder:

```sh
javac Protocol.java Tracker.java Peer.java
```

The tracker source needs to make at least 250 chunks of 10 KB. The last chunk
can be shorter. `stage4_test_source.txt` is included for a local run. Start the
tracker with:

```sh
java Tracker stage4_test_source.txt 9000 5
```

The arguments are the source file, port, and number of peers. The port defaults
to `9000` and the peer count defaults to `5`. Use at least two peers. The
tracker saves its chunk files in `tracker_chunks/` and waits until the chosen
number of peers connect.

Start one peer in each terminal. These commands make a ring of five peers:

```sh
java Peer 1 127.0.0.1 9000 9101 127.0.0.1 9102
java Peer 2 127.0.0.1 9000 9102 127.0.0.1 9103
java Peer 3 127.0.0.1 9000 9103 127.0.0.1 9104
java Peer 4 127.0.0.1 9000 9104 127.0.0.1 9105
java Peer 5 127.0.0.1 9000 9105 127.0.0.1 9101
```

For a different number of peers, use one command per peer and connect each
peer to the next peer's upload port. The last peer should connect back to the
first one. The tracker peer count must match the number of commands.

Each peer writes its chunks and `summary.txt` in `peer_<id>/`. Its completed
file goes in `completed/peer_<id>/`. For peers on different computers, use
each computer's LAN address instead of `127.0.0.1` and allow the tracker and
peer ports through the firewall. The tracker port is `9000`; the peer ports
above are `9101` through `9105`.
