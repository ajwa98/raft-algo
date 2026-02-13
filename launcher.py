"""Launcher to start and manage Raft cluster."""

import sys
import time
import subprocess
import os
import signal
import threading
from typing import Dict
from config import NODES


class ClusterManager:
    """Manage Raft cluster processes."""

    def __init__(self):
        self.processes: Dict[int, subprocess.Popen] = {}
        self.running = True

    def start_cluster(self):
        """Start all nodes."""
        print("=" * 60)
        print("Starting Raft Cluster (3 nodes)")
        print("=" * 60)

        for node_id in NODES:
            self.start_node(node_id)
            time.sleep(0.5)

        print("\nAll nodes started")
        print("\nCluster Status:")
        self._print_cluster_info()

    def start_node(self, node_id: int):
        """Start a single node."""
        host, port = NODES[node_id]
        print(f"Starting Node {node_id} on {host}:{port}...")

        node_script = f"""
import sys
sys.path.insert(0, '{os.getcwd()}')
from node import RaftNode
import time

node = RaftNode({node_id})
node.start()

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    node.stop()
"""

        script_file = f"/tmp/raft_node_{node_id}.py"
        with open(script_file, "w") as f:
            f.write(node_script)

        proc = subprocess.Popen(
            [sys.executable, script_file],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1
        )
        self.processes[node_id] = proc

    def kill_node(self, node_id: int):
        """Kill a node."""
        if node_id in self.processes:
            print(f"Killing Node {node_id}...")
            self.processes[node_id].send_signal(signal.SIGTERM)
            try:
                self.processes[node_id].wait(timeout=2)
                print(f"Node {node_id} stopped")
            except subprocess.TimeoutExpired:
                self.processes[node_id].kill()
                print(f"Node {node_id} killed (forced)")
            del self.processes[node_id]

    def restart_node(self, node_id: int):
        """Restart a node."""
        if node_id in self.processes:
            self.kill_node(node_id)
        time.sleep(1)
        self.start_node(node_id)
        print(f"Node {node_id} restarted")

    def _print_cluster_info(self):
        """Print cluster information."""
        for node_id in NODES:
            host, port = NODES[node_id]
            status = "Running" if node_id in self.processes else "Stopped"
            print(f"  Node {node_id}: {host}:{port} - {status}")

    def interactive_shell(self):
        """Interactive shell for cluster management."""
        print("\n" + "=" * 60)
        print("Raft Cluster Interactive Shell")
        print("=" * 60)
        print("\nCommands:")
        print("  set <key> <value>     - Set a key-value pair")
        print("  get <key>             - Get a value")
        print("  kill <node_id>        - Kill a node (1, 2, or 3)")
        print("  restart <node_id>     - Restart a node")
        print("  status                - Show cluster status")
        print("  help                  - Show commands")
        print("  exit                  - Exit")
        print("=" * 60 + "\n")

        while self.running:
            try:
                cmd = input("raft> ").strip()

                if not cmd:
                    continue

                parts = cmd.split()
                command = parts[0].lower()

                if command == "set":
                    if len(parts) < 3:
                        print("Usage: set <key> <value>")
                        continue
                    key = parts[1]
                    value = " ".join(parts[2:])
                    self._run_client_command(f"SET {key} {value}")

                elif command == "get":
                    if len(parts) < 2:
                        print("Usage: get <key>")
                        continue
                    self._run_client_command(f"GET {parts[1]}")

                elif command == "kill":
                    if len(parts) < 2:
                        print("Usage: kill <node_id>")
                        continue
                    try:
                        node_id = int(parts[1])
                        if node_id not in NODES:
                            print(f"Invalid node ID: {node_id}")
                            continue
                        self.kill_node(node_id)
                        print("Waiting for leader election...")
                        time.sleep(2)
                        self._print_cluster_info()
                    except ValueError:
                        print("Node ID must be a number")

                elif command == "restart":
                    if len(parts) < 2:
                        print("Usage: restart <node_id>")
                        continue
                    try:
                        node_id = int(parts[1])
                        if node_id not in NODES:
                            print(f"Invalid node ID: {node_id}")
                            continue
                        self.restart_node(node_id)
                        time.sleep(1)
                        self._print_cluster_info()
                    except ValueError:
                        print("Node ID must be a number")

                elif command == "status":
                    self._print_cluster_info()

                elif command == "help":
                    print("\nCommands:")
                    print("  set <key> <value>     - Set a key-value pair")
                    print("  get <key>             - Get a value")
                    print("  kill <node_id>        - Kill a node (1, 2, or 3)")
                    print("  restart <node_id>     - Restart a node")
                    print("  status                - Show cluster status")
                    print("  exit                  - Exit")

                elif command == "exit":
                    break

                else:
                    print(f"Unknown command: {command}")

            except KeyboardInterrupt:
                print("\nUse 'exit' to quit")
            except Exception as e:
                print(f"Error: {e}")

    def _run_client_command(self, cmd: str):
        """Run client command."""
        try:
            result = subprocess.run(
                [sys.executable, "client.py"] + cmd.split(),
                cwd=os.getcwd(),
                capture_output=True,
                text=True,
                timeout=5
            )
            if result.stdout:
                print(result.stdout.strip())
            if result.stderr:
                print("Error:", result.stderr.strip())
        except subprocess.TimeoutExpired:
            print("Request timeout - cluster may be unavailable")
        except Exception as e:
            print(f"Client error: {e}")

    def cleanup(self):
        """Clean up all processes."""
        print("\nShutting down cluster...")
        for node_id in list(self.processes.keys()):
            self.kill_node(node_id)
        print("Cluster shut down")


def main():
    manager = ClusterManager()

    try:
        manager.start_cluster()
        time.sleep(3)
        manager.interactive_shell()
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
    finally:
        manager.cleanup()


if __name__ == "__main__":
    main()
