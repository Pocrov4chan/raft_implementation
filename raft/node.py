import asyncio
import dataclasses
import json
import os
import random
import time
from typing import Any

from raft.config import Settings
from raft.models import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LogEntry,
    NodeState,
    RequestVoteRequest,
    RequestVoteResponse,
)
from raft.rpc import request


class RaftNode:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.node_id = settings.node_id
        self.peer_urls = settings.peer_urls

        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []

        self.commit_index = -1
        self.last_applied = -1
        self.state = NodeState.FOLLOWER
        self.current_leader: str | None = None
        self.current_leader_url: str | None = None

        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self.data: dict[str, Any] = {}

        self._lock = asyncio.Lock()
        self._election_reset = asyncio.Event()
        self._task: asyncio.Task | None = None

        self._load()

    @property
    def _majority(self) -> int:
        return (len(self.peer_urls) + 2) // 2

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run_loop(self) -> None:
        while True:
            async with self._lock:
                state = self.state

            if state == NodeState.LEADER:
                await self._broadcast()
                await asyncio.sleep(self.settings.heartbeat_interval_ms / 1000)
            else:
                timeout = random.randint(
                    self.settings.election_timeout_min_ms,
                    self.settings.election_timeout_max_ms,
                ) / 1000
                self._election_reset.clear()
                try:
                    await asyncio.wait_for(self._election_reset.wait(), timeout=timeout)
                except TimeoutError:
                    await self._start_election()

    def _reset_election_timer(self) -> None:
        self._election_reset.set()

    async def _start_election(self) -> None:
        async with self._lock:
            self.state = NodeState.CANDIDATE
            self.current_term += 1
            self.voted_for = self.node_id
            self.current_leader = None
            self.current_leader_url = None
            term = self.current_term
            last_log_index = len(self.log) - 1
            last_log_term = self.log[-1].term if self.log else 0
            self._persist()

        body = dataclasses.asdict(RequestVoteRequest(
            term=term,
            candidate_id=self.node_id,
            last_log_index=last_log_index,
            last_log_term=last_log_term,
        ))

        async def call(url: str) -> RequestVoteResponse:
            data = await request(
                "POST", f"{url}/raft/request-vote", body, self.settings.http_timeout_s
            )
            return RequestVoteResponse(**data)

        responses = await asyncio.gather(
            *(call(url) for url in self.peer_urls), return_exceptions=True
        )

        async with self._lock:
            if self.state != NodeState.CANDIDATE or self.current_term != term:
                return
            votes = 1
            for resp in responses:
                if isinstance(resp, Exception):
                    continue
                if resp.term > self.current_term:
                    self._step_down(resp.term)
                    return
                if resp.vote_granted:
                    votes += 1
            if votes >= self._majority:
                self._become_leader()

    def _become_leader(self) -> None:
        self.state = NodeState.LEADER
        self.current_leader = self.node_id
        self.current_leader_url = self.settings.self_url or None
        self.log.append(LogEntry(term=self.current_term, command={}))
        next_idx = len(self.log)
        for url in self.peer_urls:
            self.next_index[url] = next_idx
            self.match_index[url] = -1
        self._persist()

    def _step_down(self, new_term: int) -> None:
        self.current_term = new_term
        self.state = NodeState.FOLLOWER
        self.voted_for = None
        self._persist()
        self._reset_election_timer()

    async def handle_request_vote(self, req: RequestVoteRequest) -> RequestVoteResponse:
        async with self._lock:
            if req.term > self.current_term:
                self._step_down(req.term)

            granted = False
            if req.term >= self.current_term:
                free_to_vote = self.voted_for in (None, req.candidate_id)
                my_last_index = len(self.log) - 1
                my_last_term = self.log[-1].term if self.log else 0
                log_ok = (req.last_log_term > my_last_term) or (
                    req.last_log_term == my_last_term and req.last_log_index >= my_last_index
                )
                if free_to_vote and log_ok:
                    granted = True
                    self.voted_for = req.candidate_id
                    self._persist()
                    self._reset_election_timer()

            return RequestVoteResponse(term=self.current_term, vote_granted=granted)

    async def handle_append_entries(self, req: AppendEntriesRequest) -> AppendEntriesResponse:
        async with self._lock:
            if req.term > self.current_term:
                self._step_down(req.term)

            if req.term < self.current_term:
                return AppendEntriesResponse(
                    term=self.current_term, success=False, match_index=-1
                )

            self.state = NodeState.FOLLOWER
            self.current_leader = req.leader_id
            if req.leader_addr:
                self.current_leader_url = req.leader_addr
            self._reset_election_timer()

            if req.prev_log_index >= 0:
                if len(self.log) <= req.prev_log_index:
                    return AppendEntriesResponse(
                        term=self.current_term,
                        success=False,
                        match_index=len(self.log) - 1,
                    )
                if self.log[req.prev_log_index].term != req.prev_log_term:
                    self.log = self.log[: req.prev_log_index]
                    self._persist()
                    return AppendEntriesResponse(
                        term=self.current_term,
                        success=False,
                        match_index=req.prev_log_index - 1,
                    )

            log_changed = False
            insert_at = req.prev_log_index + 1
            for i, entry in enumerate(req.entries):
                idx = insert_at + i
                if idx < len(self.log):
                    if self.log[idx].term != entry.term:
                        self.log = self.log[:idx]
                        self.log.append(entry)
                        log_changed = True
                else:
                    self.log.append(entry)
                    log_changed = True

            if log_changed:
                self._persist()

            if req.leader_commit > self.commit_index:
                self.commit_index = min(req.leader_commit, len(self.log) - 1)
                self._apply_committed()

            return AppendEntriesResponse(
                term=self.current_term,
                success=True,
                match_index=len(self.log) - 1,
            )

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            self.data.update(self.log[self.last_applied].command)

    async def _broadcast(self) -> int:
        async with self._lock:
            if self.state != NodeState.LEADER:
                return 0
            term = self.current_term
            commit_index = self.commit_index

        results = await asyncio.gather(
            *(self._replicate(url, term, commit_index) for url in self.peer_urls),
            return_exceptions=True,
        )
        return 1 + sum(1 for r in results if r is True)

    async def _replicate(self, url: str, term: int, commit_index: int) -> bool:
        async with self._lock:
            if self.state != NodeState.LEADER or self.current_term != term:
                return False
            next_idx = self.next_index.get(url, len(self.log))
            prev_log_index = next_idx - 1
            prev_log_term = (
                self.log[prev_log_index].term if 0 <= prev_log_index < len(self.log) else 0
            )
            entries = list(self.log[next_idx:])

        req = AppendEntriesRequest(
            term=term,
            leader_id=self.node_id,
            leader_addr=self.settings.self_url,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=commit_index,
        )

        try:
            data = await request(
                "POST",
                f"{url}/raft/append-entries",
                dataclasses.asdict(req),
                self.settings.http_timeout_s,
            )
        except Exception:
            return False
        resp = AppendEntriesResponse(**data)

        async with self._lock:
            if resp.term > self.current_term:
                self._step_down(resp.term)
                return False
            if self.state != NodeState.LEADER or self.current_term != term:
                return False

            if resp.success:
                self.match_index[url] = resp.match_index
                self.next_index[url] = resp.match_index + 1
                self._try_advance_commit_index()
                return True
            self.next_index[url] = max(0, resp.match_index + 1)
            return False

    def _try_advance_commit_index(self) -> None:
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n].term != self.current_term:
                continue
            count = 1 + sum(1 for mi in self.match_index.values() if mi >= n)
            if count >= self._majority:
                self.commit_index = n
                self._apply_committed()
                break

    async def append_command(self, command: dict[str, Any]) -> bool:
        async with self._lock:
            if self.state != NodeState.LEADER:
                return False
            self.log.append(LogEntry(term=self.current_term, command=command))
            new_index = len(self.log) - 1
            term = self.current_term
            self._persist()

        await self._broadcast()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            async with self._lock:
                if self.state != NodeState.LEADER or self.current_term != term:
                    return False
                if self.commit_index >= new_index:
                    return True
            await asyncio.sleep(0.01)

        raise TimeoutError(f"Entry {new_index} not committed within deadline")

    async def confirm_leadership(self) -> bool:
        async with self._lock:
            term = self.current_term
        successes = await self._broadcast()
        async with self._lock:
            return (
                self.state == NodeState.LEADER
                and self.current_term == term
                and successes >= self._majority
            )

    def _persist(self) -> None:
        path = self.settings.persist_path
        if not path:
            return
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [dataclasses.asdict(e) for e in self.log],
        }
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def _load(self) -> None:
        path = self.settings.persist_path
        if not path or not os.path.exists(path):
            return
        with open(path) as f:
            state = json.load(f)
        self.current_term = state["current_term"]
        self.voted_for = state["voted_for"]
        self.log = [LogEntry(**e) for e in state["log"]]
