import os
from dataclasses import dataclass, field


def _env(key: str, default: str) -> str:
    return os.environ.get(key, default)


@dataclass
class Settings:
    node_id: str = field(default_factory=lambda: _env("RAFT_NODE_ID", "node1"))
    self_url: str = field(default_factory=lambda: _env("RAFT_SELF_URL", ""))
    peers: str = field(default_factory=lambda: _env("RAFT_PEERS", ""))
    host: str = field(default_factory=lambda: _env("RAFT_HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: int(_env("RAFT_PORT", "8000")))
    election_timeout_min_ms: int = field(
        default_factory=lambda: int(_env("RAFT_ELECTION_TIMEOUT_MIN_MS", "150"))
    )
    election_timeout_max_ms: int = field(
        default_factory=lambda: int(_env("RAFT_ELECTION_TIMEOUT_MAX_MS", "300"))
    )
    heartbeat_interval_ms: int = field(
        default_factory=lambda: int(_env("RAFT_HEARTBEAT_INTERVAL_MS", "50"))
    )
    http_timeout_s: float = field(
        default_factory=lambda: float(_env("RAFT_HTTP_TIMEOUT_S", "0.1"))
    )
    persist_path: str = field(default_factory=lambda: _env("RAFT_PERSIST_PATH", ""))

    @property
    def peer_urls(self) -> list[str]:
        return [p.strip() for p in self.peers.split(",") if p.strip()]


settings = Settings()
