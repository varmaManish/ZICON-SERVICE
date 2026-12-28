import json
import os
from dataclasses import dataclass, field
from pathlib import Path

CONTRACTS = Path(__file__).resolve().parent.parent / "contracts"


def retention() -> dict:
    return json.loads((CONTRACTS / "retention.json").read_text())


@dataclass
class Settings:
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    database_url: str = field(default_factory=lambda: os.getenv(
        "POLLER_DATABASE_URL", "postgresql://poller_rw:poller_rw@localhost:5432/market"))
    binance_rest_url: str = field(default_factory=lambda: os.getenv(
        "BINANCE_REST_URL", "https://api.binance.com"))
    binance_ws_url: str = field(default_factory=lambda: os.getenv(
        "BINANCE_WS_URL", "wss://stream.binance.com:9443"))
    flush_interval: float = 1.0
    node_id: str = field(default_factory=lambda: os.getenv("NODE_ID", f"ingestor-{os.getpid()}"))
