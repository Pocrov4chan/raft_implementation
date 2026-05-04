import asyncio
import dataclasses
import json
from http.server import BaseHTTPRequestHandler

from raft.models import AppendEntriesRequest, LogEntry, NodeState, RequestVoteRequest
from raft.node import RaftNode
from raft.rpc import request


def make_handler(node: RaftNode, loop: asyncio.AbstractEventLoop) -> type[BaseHTTPRequestHandler]:
    def run(coro):
        return asyncio.run_coroutine_threadsafe(coro, loop).result(timeout=10)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args) -> None:
            pass

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(length)) if length else {}

        def _send(self, status: int, data: dict) -> None:
            body = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send(200, {"status": "ok"})
            elif self.path == "/status":
                self._send(200, run(_status(node)))
            elif self.path == "/data":
                status, body = run(_read_data(node))
                self._send(status, body)
            else:
                self._send(404, {"detail": "not found"})

        def do_PUT(self) -> None:
            if self.path != "/data":
                self._send(404, {"detail": "not found"})
                return
            status, body = run(_write_data(node, self._read_json()))
            self._send(status, body)

        def do_POST(self) -> None:
            payload = self._read_json()
            if self.path == "/raft/request-vote":
                resp = run(node.handle_request_vote(RequestVoteRequest(**payload)))
                self._send(200, dataclasses.asdict(resp))
            elif self.path == "/raft/append-entries":
                payload["entries"] = [LogEntry(**e) for e in payload.get("entries", [])]
                resp = run(node.handle_append_entries(AppendEntriesRequest(**payload)))
                self._send(200, dataclasses.asdict(resp))
            else:
                self._send(404, {"detail": "not found"})

    return Handler


async def _status(node: RaftNode) -> dict:
    async with node._lock:
        return {
            "node_id": node.node_id,
            "state": node.state.value,
            "term": node.current_term,
            "leader": node.current_leader,
            "log_length": len(node.log),
            "commit_index": node.commit_index,
        }


async def _read_data(node: RaftNode) -> tuple[int, dict]:
    async with node._lock:
        state = node.state
        leader_url = node.current_leader_url

    if state == NodeState.LEADER:
        if not await node.confirm_leadership():
            return 503, {"detail": "leadership not confirmed"}
        async with node._lock:
            return 200, {
                "data": dict(node.data),
                "leader": node.current_leader,
                "term": node.current_term,
            }

    if leader_url is None:
        return 503, {"detail": "no leader known, try again shortly"}

    try:
        body = await request("GET", f"{leader_url}/data", None, timeout=5.0)
        return 200, body
    except Exception as exc:
        return 502, {"detail": f"leader proxy failed: {exc}"}


async def _write_data(node: RaftNode, body: dict) -> tuple[int, dict]:
    async with node._lock:
        state = node.state
        leader_url = node.current_leader_url

    if state == NodeState.LEADER:
        try:
            committed = await node.append_command(body)
        except TimeoutError:
            return 503, {"detail": "could not achieve majority commit in time"}
        if not committed:
            return 503, {"detail": "lost leadership during commit"}
        async with node._lock:
            return 200, {"data": dict(node.data), "committed": True}

    if leader_url is None:
        return 503, {"detail": "no leader known, try again shortly"}

    try:
        result = await request("PUT", f"{leader_url}/data", body, timeout=5.0)
        return 200, result
    except Exception as exc:
        return 502, {"detail": f"leader proxy failed: {exc}"}
