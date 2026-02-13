"""
Raft Node implementation
Main component handling leader election and log replication
"""

import socket
import threading
import time
import random
import json
import logging
import os
from typing import Dict, Any, Optional, List
from enum import Enum
from dataclasses import dataclass
from config import NODES, ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX, HEARTBEAT_INTERVAL, BUFFER_SIZE, REQUEST_TIMEOUT
from communication import (
    RaftMessage,
    RequestVoteMessage,
    RequestVoteResponseMessage,
    AppendEntriesMessage,
    AppendEntriesResponseMessage,
    ClientRequestMessage,
    ClientResponseMessage,
    send_message,
)

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - Node %(node_id)d - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
    ]
)


class NodeState(Enum):
    """Raft node states"""
    FOLLOWER = "Follower"
    CANDIDATE = "Candidate"
    LEADER = "Leader"


@dataclass
class LogEntry:
    """Log entry in Raft log"""
    term: int
    operation: str
    key: str = None
    value: Any = None

    def to_dict(self):
        return {
            "term": self.term,
            "operation": self.operation,
            "key": self.key,
            "value": self.value,
        }

    @staticmethod
    def from_dict(data):
        return LogEntry(
            term=data["term"],
            operation=data["operation"],
            key=data.get("key"),
            value=data.get("value"),
        )


class RaftNode:
    """Raft consensus node"""

    def __init__(self, node_id: int):
        self.node_id = node_id
        self.host, self.port = NODES[node_id]

        # Get logger for this node (initialize early - needed by _recover_data)
        self.logger = logging.getLogger(f"Node-{node_id}")
        self.logger = logging.LoggerAdapter(
            logging.getLogger(),
            {"node_id": node_id}
        )

        # Raft state (all nodes)
        self.current_term = 0
        self.voted_for: Optional[int] = None
        self.log: List[LogEntry] = []
        self.commit_index = 0
        self.last_applied = 0

        # Leader state
        self.next_index: Dict[int, int] = {}
        self.match_index: Dict[int, int] = {}

        # Node state
        self.state = NodeState.FOLLOWER
        self.leader_id: Optional[int] = None
        self.election_timeout = self._get_election_timeout()
        self.last_heartbeat_time = time.time()

        # Persistence: Write-Ahead Log
        self.db_file = f"node_{node_id}_data.log"
        self.data: Dict[str, Any] = self._recover_data()

        # Threading
        self.lock = threading.RLock()
        self.running = True
        self.server_thread = None
        self.election_thread = None
        self.heartbeat_thread = None

    def _recover_data(self) -> Dict[str, Any]:
        """Recover data from Write-Ahead Log on startup"""
        state = {}
        if os.path.exists(self.db_file):
            try:
                with open(self.db_file, "r") as f:
                    for line in f:
                        if line.strip():
                            entry = json.loads(line)
                            state[entry['key']] = entry['value']
                self.logger.info(f"Recovered {len(state)} keys from WAL")
            except Exception as e:
                self.logger.error(f"Error recovering data: {e}")
        return state

    def _persist_entry(self, key: str, value: Any):
        """Write entry to Write-Ahead Log before applying to state machine"""
        try:
            with open(self.db_file, "a") as f:
                f.write(json.dumps({"key": key, "value": value}) + "\n")
                f.flush()  # Ensure written to disk
        except Exception as e:
            self.logger.error(f"Error persisting entry: {e}")

    def _get_election_timeout(self) -> float:
        """Get random election timeout in seconds"""
        return random.randint(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX) / 1000.0

    def start(self):
        """Start the Raft node"""
        self.logger.info(f"Starting Raft node {self.node_id}")
        self.server_thread = threading.Thread(target=self._start_server, daemon=True)
        self.election_thread = threading.Thread(target=self._election_loop, daemon=True)
        self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)

        self.server_thread.start()
        self.election_thread.start()
        self.heartbeat_thread.start()

    def stop(self):
        """Stop the Raft node"""
        self.logger.info(f"Stopping Raft node {self.node_id}")
        self.running = False

    def _start_server(self):
        """Start TCP server to accept connections"""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(5)
        self.logger.info(f"Server listening on {self.host}:{self.port}")

        while self.running:
            try:
                server.settimeout(1)
                client, addr = server.accept()
                thread = threading.Thread(
                    target=self._handle_client,
                    args=(client, addr),
                    daemon=True
                )
                thread.start()
            except socket.timeout:
                continue
            except Exception as e:
                self.logger.error(f"Server error: {e}")

        server.close()

    def _handle_client(self, client: socket.socket, addr):
        """Handle incoming connection"""
        try:
            data = b""
            while True:
                chunk = client.recv(BUFFER_SIZE)
                if not chunk:
                    break
                data += chunk
                if data.endswith(b"\n"):
                    break

            if data:
                msg_dict = json.loads(data.decode().strip())
                message = RaftMessage.from_dict(msg_dict)
                response = self._handle_message(message)

                if response:
                    response_json = json.dumps(response.to_dict()).encode() + b"\n"
                    client.sendall(response_json)

            client.close()
        except Exception as e:
            self.logger.debug(f"Client handler error: {e}")

    def _handle_message(self, message: RaftMessage) -> Optional[RaftMessage]:
        """Handle incoming message based on type"""
        with self.lock:
            if message.msg_type == "RequestVote":
                return self._handle_request_vote(message)
            elif message.msg_type == "AppendEntries":
                return self._handle_append_entries(message)
            elif message.msg_type == "ClientRequest":
                return self._handle_client_request(message)

        return None

    def _handle_request_vote(self, message: RequestVoteMessage) -> RequestVoteResponseMessage:
        """Handle RequestVote RPC"""
        # Update term if needed
        if message.term > self.current_term:
            self.current_term = message.term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.logger.info(f"Term advanced to {self.current_term}")

        # Grant vote if conditions are met
        vote_granted = False
        if message.term >= self.current_term:
            # Check if we've already voted in this term
            if self.voted_for is None or self.voted_for == message.candidate_id:
                # Check log is up-to-date (simplified: just check length)
                last_log_term = self.log[-1].term if self.log else 0
                last_log_index = len(self.log)

                if (message.last_log_term > last_log_term or
                    (message.last_log_term == last_log_term and message.last_log_index >= last_log_index)):
                    vote_granted = True
                    self.voted_for = message.candidate_id
                    self.last_heartbeat_time = time.time()
                    self.logger.info(f"Voted for node {message.candidate_id} in term {message.term}")

        response = RequestVoteResponseMessage(
            sender_id=self.node_id,
            term=self.current_term,
            vote_granted=vote_granted
        )
        return response

    def _handle_append_entries(self, message: AppendEntriesMessage) -> AppendEntriesResponseMessage:
        """Handle AppendEntries RPC (heartbeat or log replication)"""
        # Update term if needed
        if message.term > self.current_term:
            self.current_term = message.term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.logger.info(f"Term advanced to {self.current_term}")

        success = False

        if message.term >= self.current_term:
            self.leader_id = message.leader_id
            self.last_heartbeat_time = time.time()

            # Check if we have log entry at prev_log_index
            prev_log_term = 0
            if message.prev_log_index > 0 and message.prev_log_index <= len(self.log):
                prev_log_term = self.log[message.prev_log_index - 1].term

            if message.prev_log_index == 0 or prev_log_term == message.prev_log_term:
                success = True

                # Append new entries
                if message.entries:
                    # Remove conflict entries
                    self.log = self.log[:message.prev_log_index]
                    # Append new entries
                    self.log.extend(message.entries)
                    self.logger.info(f"Log replicated: {len(self.log)} entries")

                # Update commit index
                if message.leader_commit > self.commit_index:
                    self.commit_index = min(message.leader_commit, len(self.log))
                    self._apply_committed_entries()

        response = AppendEntriesResponseMessage(
            sender_id=self.node_id,
            term=self.current_term,
            success=success,
            matched_index=len(self.log) if success else 0
        )
        return response

    def _handle_client_request(self, message: ClientRequestMessage) -> ClientResponseMessage:
        """Handle client GET/SET request"""
        if self.state != NodeState.LEADER:
            # Not leader, redirect to leader
            return ClientResponseMessage(
                sender_id=self.node_id,
                success=False,
                leader_id=self.leader_id,
                error=f"Not leader. Leader is node {self.leader_id}"
            )

        if message.operation == "GET":
            # Leader can serve GET
            value = self.data.get(message.key)
            return ClientResponseMessage(
                sender_id=self.node_id,
                success=True,
                result=value
            )
        elif message.operation == "SET":
            # Add to log and replicate
            entry = LogEntry(
                term=self.current_term,
                operation="SET",
                key=message.key,
                value=message.value
            )
            self.log.append(entry)
            self.match_index[self.node_id] = len(self.log)
            self.logger.info(f"SET {message.key}={message.value} added to log")

            # TODO: replicate to majority before responding
            # For now, immediately commit and apply
            self.commit_index = len(self.log)
            self._apply_committed_entries()

            return ClientResponseMessage(
                sender_id=self.node_id,
                success=True,
                result=f"SET {message.key}={message.value}"
            )

        return ClientResponseMessage(
            sender_id=self.node_id,
            success=False,
            error="Unknown operation"
        )

    def _apply_committed_entries(self):
        """Apply committed entries to state machine with Write-Ahead Log"""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            if entry.operation == "SET":
                # Write to disk first (Write-Ahead)
                self._persist_entry(entry.key, entry.value)
                # Then update in-memory state
                self.data[entry.key] = entry.value
                self.logger.debug(f"Applied & Persisted: SET {entry.key}={entry.value}")

    def _election_loop(self):
        """Periodically check election timeout"""
        while self.running:
            time.sleep(0.05)

            with self.lock:
                elapsed = time.time() - self.last_heartbeat_time

                if self.state == NodeState.LEADER:
                    continue

                if elapsed > self.election_timeout:
                    self._start_election()

    def _start_election(self):
        """Start a new election"""
        self.current_term += 1
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id
        self.election_timeout = self._get_election_timeout()
        self.last_heartbeat_time = time.time()

        self.logger.info(f"Starting election for term {self.current_term}")

        # Send RequestVote to all peers
        votes = 1  # Vote for self
        for peer_id in NODES:
            if peer_id == self.node_id:
                continue

            message = RequestVoteMessage(
                sender_id=self.node_id,
                term=self.current_term,
                candidate_id=self.node_id,
                last_log_index=len(self.log),
                last_log_term=self.log[-1].term if self.log else 0,
            )

            host, port = NODES[peer_id]
            response = send_message(host, port, message, timeout=REQUEST_TIMEOUT)

            if response and isinstance(response, RequestVoteResponseMessage):
                if response.vote_granted:
                    votes += 1
                elif response.term > self.current_term:
                    self.current_term = response.term
                    self.state = NodeState.FOLLOWER
                    self.voted_for = None

        # Check if elected
        if votes > len(NODES) // 2:
            self._become_leader()

    def _become_leader(self):
        """Become leader"""
        self.state = NodeState.LEADER
        self.leader_id = self.node_id
        self.logger.warning(f"*** BECAME LEADER in term {self.current_term} ***")

        # Initialize next_index and match_index
        for peer_id in NODES:
            if peer_id != self.node_id:
                self.next_index[peer_id] = len(self.log) + 1
                self.match_index[peer_id] = 0

    def _heartbeat_loop(self):
        """Periodically send heartbeats if leader"""
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL / 1000.0)

            with self.lock:
                if self.state != NodeState.LEADER:
                    continue

                # Send AppendEntries to all peers
                for peer_id in NODES:
                    if peer_id == self.node_id:
                        continue

                    prev_log_index = self.next_index[peer_id] - 1
                    prev_log_term = 0
                    if prev_log_index > 0 and prev_log_index <= len(self.log):
                        prev_log_term = self.log[prev_log_index - 1].term

                    # Get entries to send
                    entries_to_send = []
                    if self.next_index[peer_id] <= len(self.log):
                        entries_to_send = [
                            e.to_dict() for e in self.log[self.next_index[peer_id] - 1:]
                        ]

                    message = AppendEntriesMessage(
                        sender_id=self.node_id,
                        term=self.current_term,
                        leader_id=self.node_id,
                        prev_log_index=prev_log_index,
                        prev_log_term=prev_log_term,
                        entries=entries_to_send,
                        leader_commit=self.commit_index,
                    )

                    host, port = NODES[peer_id]

                    def send_heartbeat():
                        try:
                            response = send_message(host, port, message, timeout=REQUEST_TIMEOUT)
                            if response and isinstance(response, AppendEntriesResponseMessage):
                                with self.lock:
                                    if response.term > self.current_term:
                                        self.current_term = response.term
                                        self.state = NodeState.FOLLOWER
                                        self.voted_for = None
                                    elif response.success:
                                        self.match_index[peer_id] = response.matched_index
                                        self.next_index[peer_id] = response.matched_index + 1
                        except Exception as e:
                            self.logger.debug(f"Heartbeat to {peer_id} failed: {e}")

                    # Send in background thread to avoid blocking
                    t = threading.Thread(target=send_heartbeat, daemon=True)
                    t.start()

    def get_status(self) -> Dict[str, Any]:
        """Get node status"""
        with self.lock:
            return {
                "node_id": self.node_id,
                "state": self.state.value,
                "term": self.current_term,
                "leader_id": self.leader_id,
                "log_length": len(self.log),
                "data": dict(self.data),
                "voted_for": self.voted_for,
            }
