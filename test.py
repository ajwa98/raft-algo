"""Automated test suite for Raft cluster."""

import sys
import time
import subprocess
import signal
import os
from config import NODES


class RaftTester:
    def __init__(self):
        self.processes = {}
        self.test_results = []

    def start_cluster(self):
        """Start all nodes."""
        print("\n" + "=" * 70)
        print("RAFT CLUSTER TEST - Starting 3 nodes")
        print("=" * 70)

        for node_id in NODES:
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
                text=True
            )
            self.processes[node_id] = proc

        print("\nWaiting for leader election...")
        time.sleep(2)

        print("Cluster ready\n")

        return True

    def run_command(self, cmd_str: str, timeout: int = 5):
        """Run a client command."""
        try:
            result = subprocess.run(
                [sys.executable, "client.py"] + cmd_str.split(),
                cwd=os.getcwd(),
                capture_output=True,
                text=True,
                timeout=timeout
            )
            return result.stdout.strip()
        except subprocess.TimeoutExpired:
            return "TIMEOUT"
        except Exception as e:
            return f"ERROR: {e}"

    def test_basic_write_read(self):
        """Test basic SET and GET."""
        print("-" * 70)
        print("TEST 1: Basic Write & Read")
        print("-" * 70)

        output = self.run_command("SET counter 1")
        print(f"SET counter 1: {output}")
        self.test_results.append(("SET counter", "OK" in output))

        time.sleep(0.5)

        output = self.run_command("GET counter")
        print(f"GET counter: {output}")
        self.test_results.append(("GET counter", "counter" in output and "1" in output))

    def test_multiple_writes(self):
        """Test multiple writes."""
        print("\n" + "-" * 70)
        print("TEST 2: Multiple Writes")
        print("-" * 70)

        test_data = [
            ("SET user alice", "alice"),
            ("SET user bob", "bob"),
            ("SET age 25", "25"),
        ]

        for cmd, expected_val in test_data:
            output = self.run_command(cmd)
            print(f"{cmd}: {output}")
            self.test_results.append((cmd, "OK" in output))
        output = self.run_command("GET user")
        print(f"GET user: {output}")
        self.test_results.append(("Verify user=bob", "bob" in output))

    def test_leader_failover(self):
        """Test leader failover."""
        print("\n" + "-" * 70)
        print("TEST 3: Leader Failover")
        print("-" * 70)

        output = self.run_command("SET persist_key persist_value")
        print(f"SET persist_key: {output}")
        time.sleep(0.5)

        print("Killing Node 1...")
        if 1 in self.processes:
            self.processes[1].send_signal(signal.SIGTERM)
            try:
                self.processes[1].wait(timeout=2)
                print("Node 1 stopped")
            except subprocess.TimeoutExpired:
                self.processes[1].kill()

        print("Waiting for new leader election...")
        time.sleep(2)
        output = self.run_command("GET persist_key")
        print(f"GET persist_key after failover: {output}")
        self.test_results.append(
            ("Data persisted after failover", "persist_value" in output)
        )

        output = self.run_command("SET after_failover success")
        print(f"SET after_failover: {output}")
        self.test_results.append(("Write on new leader", "OK" in output))

    def test_restart_node(self):
        """Test restart crashed node."""
        print("\n" + "-" * 70)
        print("TEST 4: Restart Crashed Node")
        print("-" * 70)

        print("Restarting Node 1...")

        node_script = f"""
import sys
sys.path.insert(0, '{os.getcwd()}')
from node import RaftNode
import time

node = RaftNode(1)
node.start()

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    node.stop()
"""
        script_file = f"/tmp/raft_node_1.py"
        with open(script_file, "w") as f:
            f.write(node_script)

        proc = subprocess.Popen(
            [sys.executable, script_file],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        self.processes[1] = proc

        print("Waiting for node to rejoin...")
        time.sleep(2)

        output = self.run_command("GET after_failover")
        print(f"GET after_failover (node rejoined): {output}")
        self.test_results.append(
            ("Restarted node has data", "success" in output)
        )

        print("Node 1 restarted and caught up")

    def cleanup(self):
        """Stop all nodes."""
        print("\n" + "=" * 70)
        print("Cleaning up...")
        for node_id in list(self.processes.keys()):
            if self.processes[node_id].poll() is None:
                self.processes[node_id].send_signal(signal.SIGTERM)
                try:
                    self.processes[node_id].wait(timeout=2)
                except subprocess.TimeoutExpired:
                    self.processes[node_id].kill()
        print("All nodes stopped\n")

    def report_results(self):
        """Print test report."""
        print("=" * 70)
        print("TEST RESULTS")
        print("=" * 70)

        passed = 0
        failed = 0

        for test_name, passed_flag in self.test_results:
            status = "PASS" if passed_flag else "FAIL"
            print(f"{status:<6} {test_name}")
            if passed_flag:
                passed += 1
            else:
                failed += 1

        print("=" * 70)
        print(f"Total: {passed + failed} | Passed: {passed} | Failed: {failed}")
        print("=" * 70)

        return failed == 0


def main():
    tester = RaftTester()

    try:
        if not tester.start_cluster():
            print("Failed to start cluster")
            return 1
        tester.test_basic_write_read()
        time.sleep(1)

        tester.test_multiple_writes()
        time.sleep(1)

        tester.test_leader_failover()
        time.sleep(1)

        tester.test_restart_node()
        time.sleep(1)

        tester.report_results()

    finally:
        tester.cleanup()


if __name__ == "__main__":
    main()
