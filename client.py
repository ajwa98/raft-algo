"""Client for interacting with Raft cluster via TCP."""

import sys
import socket
from typing import Optional
from config import NODES
from communication import ClientRequestMessage, ClientResponseMessage, send_message


class RaftClient:
    """Raft cluster client."""

    def __init__(self):
        self.nodes = NODES
        self.current_leader = None

    def _send_request(
        self, operation: str, key: str = None, value: str = None
    ) -> Optional[dict]:
        """Send request to cluster, attempting to find current leader."""

        if self.current_leader:
            host, port = self.nodes[self.current_leader]
            result = self._send_to_node(host, port, operation, key, value)
            if result and result["success"]:
                return result
            elif result and result.get("leader_id"):
                self.current_leader = result["leader_id"]

        for node_id in self.nodes:
            host, port = self.nodes[node_id]
            result = self._send_to_node(host, port, operation, key, value)
            if result:
                if result["success"]:
                    self.current_leader = node_id
                    return result
                elif result.get("leader_id"):
                    self.current_leader = result["leader_id"]
                    host, port = self.nodes[self.current_leader]
                    return self._send_to_node(host, port, operation, key, value)
            else:
                pass

        print(f"DEBUG: All nodes returned None for {operation}")
        return None

    def _send_to_node(
        self, host: str, port: int, operation: str, key: str = None, value: str = None
    ) -> Optional[dict]:
        """Send request to specific node."""
        try:
            message = ClientRequestMessage(
                sender_id=0, operation=operation, key=key, value=value
            )
            response = send_message(host, port, message, timeout=5)

            if response and isinstance(response, ClientResponseMessage):
                return {
                    "success": response.success,
                    "result": response.result,
                    "leader_id": response.leader_id,
                    "error": response.error,
                }
            elif response is None:
                pass
            else:
                print(f"Unexpected response type: {type(response)}")
        except Exception as e:
            print(f"Exception connecting to {host}:{port}: {type(e).__name__}: {e}")

        return None

    def set(self, key: str, value: str) -> bool:
        """Set a key-value pair."""
        result = self._send_request("SET", key, value)
        if result and result["success"]:
            print(f"OK {key} = {value}")
            return True
        else:
            error = result.get("error") if result else "Unknown error"
            print(f"ERROR: {error}")
            return False

    def get(self, key: str) -> Optional[str]:
        """Get a value by key."""
        result = self._send_request("GET", key)
        if result and result["success"]:
            value = result.get("result")
            print(f"{key} = {value}")
            return value
        else:
            error = result.get("error") if result else "Unknown error"
            print(f"ERROR: {error}")
            return None


def main():
    """CLI interface."""
    client = RaftClient()

    if len(sys.argv) < 2:
        print("Usage: python client.py [GET key | SET key value | status]")
        sys.exit(1)

    command = sys.argv[1].upper()

    if command == "GET":
        if len(sys.argv) < 3:
            print("Usage: python client.py GET key")
            sys.exit(1)
        client.get(sys.argv[2])

    elif command == "SET":
        if len(sys.argv) < 4:
            print("Usage: python client.py SET key value")
            sys.exit(1)
        client.set(sys.argv[2], sys.argv[3])

    elif command == "STATUS":
        for node_id in NODES:
            host, port = NODES[node_id]
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(1)
                sock.connect((host, port))
                sock.close()
                print(f"Node {node_id} running on {host}:{port}")
            except:
                print(f"Node {node_id} not accessible on {host}:{port}")
    else:
        print(f"Unknown command: {command}")
        sys.exit(1)


if __name__ == "__main__":
    main()
