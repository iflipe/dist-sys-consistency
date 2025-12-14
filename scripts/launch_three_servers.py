from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
from dataclasses import dataclass
from typing import Iterable, List

from dotenv import load_dotenv


@dataclass(frozen=True)
class Node:
    server_id: int
    port: int


def build_peers(node: Node, nodes: Iterable[Node], host: str) -> str:
    entries: List[str] = []
    for peer in nodes:
        if peer.server_id == node.server_id:
            continue
        entries.append(f"{peer.server_id}=http://{host}:{peer.port}")
    return ",".join(entries)


def spawn_server(
    node: Node,
    nodes: Iterable[Node],
    host: str,
    mode: str,
    delay_probability: float,
    delay_seconds: float,
) -> subprocess.Popen:
    env = os.environ.copy()
    env.update(
        {
            "SERVER_ID": str(node.server_id),
            "CONSISTENCY_MODE": mode,
            "PEER_URLS": build_peers(node, nodes, host),
            "REPLICATION_DELAY_PROBABILITY": str(delay_probability),
            "REPLICATION_DELAY_SECONDS": str(delay_seconds),
        }
    )
    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "app.main:app",
        "--host",
        host,
        "--port",
        str(node.port),
    ]
    return subprocess.Popen(command, env=env)


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Launch three FastAPI servers with distinct configuration."
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host interface to bind (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--mode",
        choices=["eventual", "causal"],
        default=os.getenv("CONSISTENCY_MODE", "eventual"),
        help="Consistency mode to run on all nodes",
    )
    parser.add_argument(
        "--delay-probability",
        type=float,
        default=float(os.getenv("REPLICATION_DELAY_PROBABILITY", "0.0")),
        help="Replication delay probability",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=float(os.getenv("REPLICATION_DELAY_SECONDS", "0.0")),
        help="Replication delay duration",
    )
    parser.add_argument(
        "--base-port",
        type=int,
        default=9001,
        help="First port to bind; subsequent nodes increment by one",
    )
    args = parser.parse_args()

    nodes = [
        Node(server_id=1, port=args.base_port),
        Node(server_id=2, port=args.base_port + 1),
        Node(server_id=3, port=args.base_port + 2),
    ]

    processes: List[subprocess.Popen] = []

    try:
        for node in nodes:
            process = spawn_server(
                node,
                nodes,
                host=args.host,
                mode=args.mode,
                delay_probability=args.delay_probability,
                delay_seconds=args.delay_seconds,
            )
            processes.append(process)
            print(f"Started server {node.server_id} on http://{args.host}:{node.port}")

        print("Servers running. Press Ctrl+C to stop all.")
        for process in processes:
            process.wait()
    except KeyboardInterrupt:
        print("Stopping servers...")
    finally:
        for process in processes:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
        for process in processes:
            if process.poll() is None:
                process.wait(timeout=5)
        for process in processes:
            if process.poll() is None:
                process.kill()


if __name__ == "__main__":
    main()
