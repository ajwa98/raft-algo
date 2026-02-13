"""Raft cluster configuration."""

NODES = {
    1: ("localhost", 5001),
    2: ("localhost", 5002),
    3: ("localhost", 5003),
}

# Timeouts in milliseconds
ELECTION_TIMEOUT_MIN = 150
ELECTION_TIMEOUT_MAX = 300
HEARTBEAT_INTERVAL = 50

# TCP settings
BUFFER_SIZE = 4096
REQUEST_TIMEOUT = 5
