# jgossip

A minimal peer-to-peer gossip protocol implementation in Java using UDP.

## Overview

`jgossip` simulates a distributed cluster where nodes periodically exchange heartbeat messages to discover and monitor peers. Each node maintains a local view of the cluster and marks peers as **ALIVE** or **DEAD** based on the last time they were seen.

## How It Works

1. Each node starts on a given port and opens a UDP socket for communication.

2. Optionally connects to seed nodes by sending an initial heartbeat message to bootstrap peer discovery.

3. Two background loops run concurrently:
   - **Receiver loop**: listens for incoming heartbeat messages, deserializes them, and:
     - Updates the sender’s `lastSeen` timestamp
     - Merges any newly discovered peers into the local peer list

   - **Heartbeat loop**: periodically:
     - Sends a heartbeat (including its known peers) to all known nodes
     - Introduces a small random delay to avoid synchronized bursts

4. Gossip propagation:
   - Each heartbeat contains a list of known peers
   - Over time, peer information spreads transitively across the cluster
   - Nodes gradually converge toward a consistent view of membership

5. Failure detection:
   - Each peer is tracked with a `lastSeen` timestamp
   - If a peer has not been heard from within `DEAD_PEER_THRESHOLD`, it is marked as **DEAD**
   - Dead peers are still kept in the list but visually distinguished

6. The terminal UI refreshes continuously to show:
   - Known peers
   - Time since last heartbeat
   - Current status (**ALIVE** / **DEAD**)

## Start multiple nodes

Run each command in separate terminals:

```bash
./mvnw clean compile exec:java -Dport="8000" -q
./mvnw clean compile exec:java -Dport="8001" -Dseeds="127.0.0.1:8000" -q
./mvnw clean compile exec:java -Dport="8002" -Dseeds="127.0.0.1:8000" -q
```

## Configuration

- `HEARTBEAT_INTERVAL`: default 500ms
- `DEAD_PEER_THRESHOLD`: default 2500ms

## Notes

- Designed for local testing (`127.0.0.1`)
- Uses Java virtual threads for concurrency
- It is a toy (no security, no retries, no network partitions handling)
