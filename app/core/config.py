import os
from dataclasses import dataclass, field
from typing import List, Optional

ALLOWED_ROLES = {"leader", "follower"}


def normalize_url(url: str) -> str:
    return url.strip().rstrip("/")


@dataclass
class NodeSettings:
    node_id: str = "node-1"
    host: str = "127.0.0.1"
    port: int = 8001
    storage_path: str = "data/node1_blockchain.json"
    peers_path: Optional[str] = None
    consensus_path: Optional[str] = None
    initial_peers: List[str] = field(default_factory=list)
    sync_interval: float = 5.0
    auto_sync_on_startup: bool = True
    # Параметры согласования (фиксированный лидер + кворум)
    role: str = "leader"
    leader_url: Optional[str] = None
    consensus_enabled: bool = False
    quorum_size: Optional[int] = None
    consensus_timeout: float = 5.0

    def __post_init__(self) -> None:
        if self.role not in ALLOWED_ROLES:
            raise ValueError(f"Unsupported node role: {self.role}. Allowed: {ALLOWED_ROLES}")

        base, ext = os.path.splitext(self.storage_path)
        if not self.peers_path:
            self.peers_path = f"{base}_peers{ext or '.json'}"
        if not self.consensus_path:
            self.consensus_path = f"{base}_consensus{ext or '.json'}"

        if self.role == "follower" or (self.quorum_size is not None and self.quorum_size > 1):
            self.consensus_enabled = True

        if self.quorum_size is None:
            self.quorum_size = 2 if self.consensus_enabled else 1

        if self.leader_url:
            self.leader_url = normalize_url(self.leader_url)
        elif self.role == "leader":
            self.leader_url = self.address

    @property
    def address(self) -> str:
        return f"http://{self.host}:{self.port}"

    @classmethod
    def from_env(cls) -> "NodeSettings":
        raw_peers = os.getenv("NODE_PEERS", "")
        peers = [normalize_url(p) for p in raw_peers.split(",") if p.strip()]
        port = int(os.getenv("NODE_PORT", "8001"))
        node_id = os.getenv("NODE_ID", f"node-{port}")
        storage_path = os.getenv("STORAGE_PATH", f"data/{node_id}_blockchain.json")
        role = os.getenv("NODE_ROLE", "leader").strip().lower()
        leader_url = os.getenv("LEADER_URL") or None
        consensus_enabled = os.getenv("CONSENSUS_ENABLED", "false").lower() in {"1", "true", "yes"}
        raw_quorum = os.getenv("QUORUM_SIZE")
        quorum_size = int(raw_quorum) if raw_quorum else None
        return cls(
            node_id=node_id,
            host=os.getenv("NODE_HOST", "127.0.0.1"),
            port=port,
            storage_path=storage_path,
            peers_path=os.getenv("PEERS_PATH") or None,
            consensus_path=os.getenv("CONSENSUS_PATH") or None,
            initial_peers=peers,
            sync_interval=float(os.getenv("NODE_SYNC_INTERVAL", "5.0")),
            auto_sync_on_startup=os.getenv("NODE_AUTO_SYNC", "true").lower() not in {"0", "false", "no"},
            role=role,
            leader_url=leader_url,
            consensus_enabled=consensus_enabled,
            quorum_size=quorum_size,
            consensus_timeout=float(os.getenv("CONSENSUS_TIMEOUT", "5.0")),
        )