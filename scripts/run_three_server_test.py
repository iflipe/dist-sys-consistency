from __future__ import annotations

import asyncio
import os
from argparse import ArgumentParser
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterable, List

import httpx
import uvicorn
from dotenv import load_dotenv

from app.factory import create_causal_app, create_eventual_app
from app.services import ConsistencyMode

load_dotenv()


@dataclass(frozen=True)
class Node:
    server_id: int
    port: int


@contextmanager
def _temporary_env(overrides: dict[str, str]):
    original = {key: os.environ.get(key) for key in overrides}
    try:
        os.environ.update(overrides)
        yield
    finally:
        for key, previous in original.items():
            if previous is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = previous


def _peer_string(node: Node, nodes: Iterable[Node]) -> str:
    entries = []
    for peer in nodes:
        if peer.server_id == node.server_id:
            continue
        entries.append(f"{peer.server_id}=http://127.0.0.1:{peer.port}")
    return ",".join(entries)


def _build_app(
    node: Node,
    nodes: Iterable[Node],
    mode: ConsistencyMode,
    delay_probability: float,
    delay_seconds: float,
):
    overrides = {
        "CONSISTENCY_MODE": mode.value,
        "SERVER_ID": str(node.server_id),
        "PEER_URLS": _peer_string(node, nodes),
        "REPLICATION_DELAY_PROBABILITY": str(delay_probability),
        "REPLICATION_DELAY_SECONDS": str(delay_seconds),
    }
    factory = (
        create_eventual_app if mode is ConsistencyMode.EVENTUAL else create_causal_app
    )
    with _temporary_env(overrides):
        return factory()


async def _start_cluster(
    nodes: List[Node],
    mode: ConsistencyMode,
    delay_probability: float,
    delay_seconds: float,
):
    tasks: List[asyncio.Task[None]] = []
    servers: List[uvicorn.Server] = []
    for node in nodes:
        app = _build_app(node, nodes, mode, delay_probability, delay_seconds)
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=node.port,
            log_level="warning",
            loop="asyncio",
        )
        server = uvicorn.Server(config)
        task = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0.05)
        tasks.append(task)
        servers.append(server)
    return servers, tasks


async def _stop_cluster(servers: List[uvicorn.Server], tasks: List[asyncio.Task[None]]):
    for server in servers:
        server.should_exit = True
    await asyncio.gather(*tasks, return_exceptions=True)


async def _exercise_cluster(
    nodes: List[Node],
    mode: ConsistencyMode,
    delay_seconds: float,
) -> None:
    url_prefix = f"http://127.0.0.1:%d/{mode.value}"
    async with httpx.AsyncClient(timeout=5.0) as client:
        post_response = await client.post(
            url_prefix % nodes[0].port + "/messages",
            json={"author": "alice", "content": "Hello from node 1"},
        )
        post_response.raise_for_status()
        message_id = post_response.json()["id"]

        await asyncio.sleep(delay_seconds / 2)

        for node in nodes[1:]:
            feed_response = await client.get(url_prefix % node.port + "/feed")
            feed_response.raise_for_status()
            feed = feed_response.json()
            assert not any(item["id"] == message_id for item in feed), (
                f"Parent should still be in transit on node {node.server_id}"  # noqa: E501
            )

        reply_payload = {
            "author": "bob",
            "content": "Reply from node 2",
            "prev_message": message_id,
        }
        reply_response = await client.post(
            url_prefix % nodes[1].port + "/messages",
            json=reply_payload,
        )
        reply_response.raise_for_status()
        reply_id = reply_response.json()["id"]

        feed_after_reply = await client.get(url_prefix % nodes[1].port + "/feed")
        feed_after_reply.raise_for_status()
        node2_feed = feed_after_reply.json()

        if mode is ConsistencyMode.EVENTUAL:
            assert any(item["id"] == reply_id for item in node2_feed), (
                "Eventual mode should expose reply despite missing parent"
            )
            assert not any(item["id"] == message_id for item in node2_feed)
        else:
            assert not any(item["id"] == reply_id for item in node2_feed)
            pending_resp = await client.get(url_prefix % nodes[1].port + "/pending")
            pending_resp.raise_for_status()
            pending = pending_resp.json()
            assert any(item["id"] == reply_id for item in pending), (
                "Causal mode should queue reply until parent arrives"
            )

        await asyncio.sleep(delay_seconds * 3)

        final_snapshots = {}
        for node in nodes:
            feed_response = await client.get(url_prefix % node.port + "/feed")
            feed_response.raise_for_status()
            final_snapshots[node.server_id] = feed_response.json()

        for server_id, feed in final_snapshots.items():
            assert any(item["id"] == message_id for item in feed), (
                f"Parent missing from final feed on node {server_id}: {feed}"
            )
            assert any(item["id"] == reply_id for item in feed), (
                f"Reply missing from final feed on node {server_id}: {feed}"
            )

        if mode is ConsistencyMode.CAUSAL:
            pending_resp = await client.get(url_prefix % nodes[1].port + "/pending")
            pending_resp.raise_for_status()
            assert pending_resp.json() == []

    print(f"Primary message replicated with id {message_id}")
    print(f"Reply propagated with id {reply_id}")
    for server_id, feed in final_snapshots.items():
        print(f"Server {server_id} feed: {feed}")


async def main(mode: ConsistencyMode, delay_seconds: float) -> None:
    nodes = [Node(1, 9001), Node(2, 9002), Node(3, 9003)]
    servers, tasks = await _start_cluster(nodes, mode, 1.0, delay_seconds)
    try:
        await _exercise_cluster(nodes, mode, delay_seconds)
    finally:
        await _stop_cluster(servers, tasks)


if __name__ == "__main__":
    parser = ArgumentParser(description="Run three-node consistency demo")
    parser.add_argument(
        "--mode",
        choices=[m.value for m in ConsistencyMode],
        default=ConsistencyMode.EVENTUAL.value,
        help="Consistency mode to exercise",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=1.0,
        help="Artificial replication delay to highlight behavior",
    )
    args = parser.parse_args()
    asyncio.run(main(ConsistencyMode(args.mode), args.delay_seconds))
