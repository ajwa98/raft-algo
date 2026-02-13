#!/usr/bin/env python3
"""
Simple 30-second demo of Raft cluster
"""

import subprocess
import time
import sys
import os
import signal
from config import NODES


def run_cmd(cmd):
    """Run client command"""
    try:
        result = subprocess.run(
            [sys.executable, "client.py"] + cmd.split(),
            cwd=os.getcwd(),
            capture_output=True,
            text=True,
            timeout=5
        )
        return result.stdout.strip()
    except:
        return "TIMEOUT"


def main():
    print("\n" + "=" * 70)
    print("RAFT CLUSTER - 30 SECOND DEMO")
    print("=" * 70)

    # Start nodes
    print("\n[1/6] Starting 3 Raft nodes...")
    processes = {}
    for node_id in NODES:
        host, port = NODES[node_id]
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
        )
        processes[node_id] = proc
        print(f"       Node {node_id} starting...")

    print("   Waiting for leader election...")
    time.sleep(2)

    # Test 1: Write
    print("\n[2/6] Test: SET key1=value1")
    output = run_cmd("SET key1 value1")
    print(f"       {output}")

    # Test 2: Read
    print("\n[3/6] Test: GET key1")
    output = run_cmd("GET key1")
    print(f"       {output}")

    # Test 3: Kill leader
    print("\n[4/6] Test: Kill Leader (Node 1)")
    if 1 in processes:
        processes[1].terminate()
        try:
            processes[1].wait(timeout=2)
            print("       Node 1 stopped")
        except:
            processes[1].kill()

    print("   Waiting for failover...")
    time.sleep(2)

    # Test 4: Read after failover
    print("\n[5/6] Test: GET key1 (after failover)")
    output = run_cmd("GET key1")
    print(f"       {output}")

    # Test 5: Write with new leader
    print("\n[6/6] Test: SET key2=value2 (with new leader)")
    output = run_cmd("SET key2 value2")
    print(f"       {output}")

    # Cleanup
    print("\n" + "=" * 70)
    print("Demo completed! Cleaning up...")
    for node_id in list(processes.keys()):
        if node_id != 1:  # 1 already stopped
            if processes[node_id].poll() is None:
                processes[node_id].terminate()
                try:
                    processes[node_id].wait(timeout=1)
                except:
                    processes[node_id].kill()

    print("Done")
    print("\nNext steps:")
    print("  python3 launcher.py    - Interactive testing")
    print("  python3 test.py        - Run automated tests")
    print("=" * 70 + "\n")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nInterrupted")
