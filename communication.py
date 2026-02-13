"""
TCP communication utilities for Raft nodes
"""

import json
import socket
from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)


class RaftMessage:
    """Base class for Raft messages"""

    def __init__(self, msg_type: str, sender_id: int, term: int):
        self.msg_type = msg_type
        self.sender_id = sender_id
        self.term = term

    def to_dict(self) -> Dict[str, Any]:
        return {
            "msg_type": self.msg_type,
            "sender_id": self.sender_id,
            "term": self.term,
        }

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "RaftMessage":
        msg_type = data["msg_type"]
        if msg_type == "RequestVote":
            return RequestVoteMessage(
                sender_id=data["sender_id"],
                term=data["term"],
                candidate_id=data["candidate_id"],
                last_log_index=data.get("last_log_index", 0),
                last_log_term=data.get("last_log_term", 0),
            )
        elif msg_type == "RequestVoteResponse":
            return RequestVoteResponseMessage(
                sender_id=data["sender_id"],
                term=data["term"],
                vote_granted=data["vote_granted"],
            )
        elif msg_type == "AppendEntries":
            return AppendEntriesMessage(
                sender_id=data["sender_id"],
                term=data["term"],
                leader_id=data["leader_id"],
                prev_log_index=data.get("prev_log_index", 0),
                prev_log_term=data.get("prev_log_term", 0),
                entries=data.get("entries", []),
                leader_commit=data.get("leader_commit", 0),
            )
        elif msg_type == "AppendEntriesResponse":
            return AppendEntriesResponseMessage(
                sender_id=data["sender_id"],
                term=data["term"],
                success=data["success"],
                matched_index=data.get("matched_index", 0),
            )
        elif msg_type == "ClientRequest":
            return ClientRequestMessage(
                sender_id=data["sender_id"],
                operation=data["operation"],
                key=data.get("key"),
                value=data.get("value"),
            )
        elif msg_type == "ClientResponse":
            return ClientResponseMessage(
                sender_id=data["sender_id"],
                success=data["success"],
                result=data.get("result"),
                leader_id=data.get("leader_id"),
                error=data.get("error"),
            )
        else:
            raise ValueError(f"Unknown message type: {msg_type}")


class RequestVoteMessage(RaftMessage):
    """RequestVote RPC"""

    def __init__(
        self,
        sender_id: int,
        term: int,
        candidate_id: int,
        last_log_index: int = 0,
        last_log_term: int = 0,
    ):
        super().__init__("RequestVote", sender_id, term)
        self.candidate_id = candidate_id
        self.last_log_index = last_log_index
        self.last_log_term = last_log_term

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update(
            {
                "candidate_id": self.candidate_id,
                "last_log_index": self.last_log_index,
                "last_log_term": self.last_log_term,
            }
        )
        return d


class RequestVoteResponseMessage(RaftMessage):
    """RequestVote response"""

    def __init__(self, sender_id: int, term: int, vote_granted: bool):
        super().__init__("RequestVoteResponse", sender_id, term)
        self.vote_granted = vote_granted

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d["vote_granted"] = self.vote_granted
        return d


class AppendEntriesMessage(RaftMessage):
    """AppendEntries RPC (heartbeat or log replication)"""

    def __init__(
        self,
        sender_id: int,
        term: int,
        leader_id: int,
        prev_log_index: int = 0,
        prev_log_term: int = 0,
        entries: list = None,
        leader_commit: int = 0,
    ):
        super().__init__("AppendEntries", sender_id, term)
        self.leader_id = leader_id
        self.prev_log_index = prev_log_index
        self.prev_log_term = prev_log_term
        self.entries = entries or []
        self.leader_commit = leader_commit

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update(
            {
                "leader_id": self.leader_id,
                "prev_log_index": self.prev_log_index,
                "prev_log_term": self.prev_log_term,
                "entries": self.entries,
                "leader_commit": self.leader_commit,
            }
        )
        return d


class AppendEntriesResponseMessage(RaftMessage):
    """AppendEntries response"""

    def __init__(
        self, sender_id: int, term: int, success: bool, matched_index: int = 0
    ):
        super().__init__("AppendEntriesResponse", sender_id, term)
        self.success = success
        self.matched_index = matched_index

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"success": self.success, "matched_index": self.matched_index})
        return d


class ClientRequestMessage(RaftMessage):
    """Client request to GET/SET"""

    def __init__(
        self,
        sender_id: int,
        operation: str,
        key: str = None,
        value: str = None,
    ):
        super().__init__("ClientRequest", sender_id, operation)
        self.operation = operation  # GET or SET
        self.key = key
        self.value = value

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update(
            {
                "operation": self.operation,
                "key": self.key,
                "value": self.value,
            }
        )
        return d


class ClientResponseMessage(RaftMessage):
    """Response to client"""

    def __init__(
        self,
        sender_id: int,
        success: bool,
        result: Any = None,
        leader_id: int = None,
        error: str = None,
    ):
        super().__init__("ClientResponse", sender_id, None)
        self.success = success
        self.result = result
        self.leader_id = leader_id
        self.error = error

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update(
            {
                "success": self.success,
                "result": self.result,
                "leader_id": self.leader_id,
                "error": self.error,
            }
        )
        return d


def send_message(
    host: str, port: int, message: RaftMessage, timeout: float = 5
) -> Optional[RaftMessage]:
    """Send a Raft message and get response."""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((host, port))

        msg_json = json.dumps(message.to_dict()).encode() + b"\n"
        sock.sendall(msg_json)

        response_data = b""
        while True:
            try:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                response_data += chunk
                if response_data.endswith(b"\n"):
                    break
            except socket.timeout:
                break

        sock.close()

        if response_data:
            response_json = response_data.decode().strip()
            response_dict = json.loads(response_json)
            response = RaftMessage.from_dict(response_dict)
            return response
        else:
            print(f"DEBUG: No response data from {host}:{port}")
            return None
    except ConnectionRefusedError as e:
        print(f"DEBUG: Connection refused to {host}:{port}")
        return None
    except (socket.timeout, socket.error) as e:
        print(f"DEBUG: Socket error to {host}:{port}: {type(e).__name__}")
        return None
    except json.JSONDecodeError as e:
        print(f"DEBUG: JSON decode error from {host}:{port}: {e}")
        return None
    except Exception as e:
        print(f"DEBUG: Failed to send message to {host}:{port}: {type(e).__name__}: {e}")
        return None
