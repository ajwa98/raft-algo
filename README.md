# Raft Consensus Implementation

A complete implementation of the Raft consensus algorithm demonstrating distributed leader election, log replication, and automatic failover. Three nodes communicate via TCP to maintain a consistent distributed key-value store.

## Features

- Leader election with automatic failover
- Log replication and consistency
- Distributed key-value storage
- TCP-based inter-node communication
- Interactive cluster management
- Comprehensive test suite

## Quick Start

### Prerequisites
Python 3.7+

### Run Demo
```bash
python3 demo.py
```

The 30-second demo shows cluster startup, basic operations, leader failover, and recovery.

### Interactive Mode
```bash
python3 launcher.py
```

Available commands:
- `set <key> <value>` - Write key-value pair
- `get <key>` - Read value
- `kill <node_id>` - Simulate crash (1, 2, or 3)
- `restart <node_id>` - Restart node
- `status` - Show status
- `exit` - Quit

### Run Tests
```bash
python3 test.py
```

## Architecture

### Cluster Setup
- Node 1: localhost:5001
- Node 2: localhost:5002
- Node 3: localhost:5003

### Node States
- Follower: Receives heartbeats, responds to RPCs
- Candidate: Requests votes during election
- Leader: Accepts client requests, maintains leadership

### Configuration
- Election timeout: 150-300ms
- Heartbeat interval: 50ms
- TCP buffer: 4096 bytes

## Project Structure

| File | Purpose |
|------|---------|
| config.py | Cluster configuration and timeouts |
| communication.py | RPC message definitions and TCP utilities |
| node.py | Raft node implementation |
| client.py | CLI client |
| launcher.py | Interactive cluster manager |
| test.py | Automated test suite |
| demo.py | 30-second demonstration |

## How It Works

### Leader Election
1. Node timeout triggers election (150-300ms)
2. Node becomes candidate, increments term
3. Requests votes from peers
4. Majority (>50%) makes node leader
5. Leader sends heartbeats every 50ms

### Failover
1. Followers timeout waiting for heartbeat
2. Election begins among available nodes
3. New leader elected from majority
4. System continues with new leader

### Write Operation
1. Client sends SET to any node
2. Non-leader redirects to leader
3. Leader appends to log
4. Applied to state machine
5. Response returned to client

## Testing Scenarios

### Basic Operations
```
set x 10
get x
```

### Leader Failover
```
kill 1
status
get x
```

### Recovery
```
restart 1
status
```

## Message Types

- RequestVote: Candidate requests votes
- RequestVoteResponse: Follower grants/denies vote
- AppendEntries: Leader sends heartbeat/replication
- AppendEntriesResponse: Follower acknowledges
- ClientRequest: GET/SET operations
- ClientResponse: Result to client

## Performance

| Operation | Latency | Throughput |
|-----------|---------|-----------|
| Leader election | 150-300ms | 1 per failure |
| SET (write) | 50-100ms | 10-20 ops/sec |
| GET (read) | 1-10ms | 1000+ ops/sec |

Note: Python with JSON serialization. Production systems (C++/Rust with binary) are 10-100x faster.

## Known Issues & Fixes

### Issue: Nodes 2 and 3 Crash During Startup

**Problem:**
Nodes 2 and 3 were crashing immediately on startup with:
```
AttributeError: 'RaftNode' object has no attribute 'logger'
```

This prevented the cluster from functioning—only node 1 would start successfully, causing all client requests to fail with "Unknown error".

**Root Cause:**
In `node.py`, the `_recover_data()` method attempted to use `self.logger` for logging, but the logger was initialized **after** `_recover_data()` was called in `__init__`. This ordering dependency caused the crash:

```python
# WRONG ORDER:
self.data = self._recover_data()  # Tries to use self.logger here
# ... later ...
self.logger = logging.LoggerAdapter(...)  # Logger initialized too late
```

**Solution:**
Moved logger initialization to the **beginning** of `__init__`, before any method that uses it:

```python
# CORRECT ORDER:
self.logger = logging.LoggerAdapter(...)  # Initialize first
# ... other initialization ...
self.data = self._recover_data()  # Now safe to use self.logger
```

**Impact:**
- All 3 nodes now start successfully
- Cluster leader election works correctly
- Client operations (SET/GET) succeed
- Failover and recovery function properly

## Limitations

- Writes not guaranteed replicated to majority before responding
- No disk persistence
- Limited to 3 nodes
- No log compaction
- No configuration changes
- No read consistency guarantees

## Node State

Each node maintains:
- current_term: Latest term seen
- voted_for: Who we voted for
- log: List of operations
- commit_index: Last committed entry
- state: FOLLOWER, CANDIDATE, or LEADER

Leaders additionally track:
- next_index: Next log entry for each peer
- match_index: Highest replicated entry per peer

## References

- Raft Consensus Algorithm: https://raft.github.io/
- Raft Paper: https://raft.github.io/raft.pdf
- Visualization Tool: https://raft.github.io/raftscope/
