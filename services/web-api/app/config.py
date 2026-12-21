"""Settings read from the environment (and the repository .env, without overriding it)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
INPUT_TOPICS = ("soil-readings", "weather-readings", "farm-activities")


def load_env_file() -> None:
    """Load KEY=value pairs from the repository .env; the real environment wins."""
    for candidate in (Path.cwd() / ".env", REPO_ROOT / ".env"):
        if candidate.is_file():
            for line in candidate.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())
            return


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    storage_root: str
    region: str
    reference_dir: Path
    static_dir: Path
    farms: tuple[str, ...]
    kafka_enabled: bool
    kafka_bootstrap: str
    kafka_auth: str
    kafka_topics: tuple[str, ...] = INPUT_TOPICS
    # A live reading counts as "current" for this long; older readings are not shown.
    live_window_seconds: int = 1800
    # Nothing received for this long → the pipeline is reported as idle.
    idle_seconds: int = 120
    # Gold and alerts are shown over this many hours of event time.
    event_hours: int = 48
    # Real-time window for arrival counts and per-hop latency.
    arrival_minutes: int = 15
    extra: dict = field(default_factory=dict)


def load_settings() -> Settings:
    load_env_file()
    storage = os.getenv("WEB_STORAGE_ROOT") or os.getenv("DASHBOARD_STORAGE_ROOT") or "s3"
    farms = os.getenv("WEB_FARMS") or os.getenv("DASHBOARD_FARMS") or "DT-TMU-01,DT-CLA-02"
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    return Settings(
        storage_root=storage,
        region=os.getenv("AWS_REGION", "ap-southeast-1"),
        reference_dir=Path(os.getenv("REFERENCE_DIR", REPO_ROOT / "data" / "reference")),
        static_dir=Path(os.getenv("WEB_STATIC_DIR", REPO_ROOT / "services" / "dashboard" / "public")),
        farms=tuple(item.strip() for item in farms.split(",") if item.strip()),
        kafka_enabled=os.getenv("WEB_KAFKA_ENABLED", "true").lower() not in ("0", "false", "no"),
        kafka_bootstrap=bootstrap,
        kafka_auth=os.getenv("KAFKA_AUTH", "none"),
        live_window_seconds=_int("WEB_LIVE_WINDOW_SECONDS", 1800),
        idle_seconds=_int("WEB_IDLE_SECONDS", 120),
        event_hours=_int("WEB_EVENT_HOURS", 48),
        arrival_minutes=_int("WEB_ARRIVAL_MINUTES", 15),
    )
