"""Experiment scenarios. Every scenario runs unchanged on both architectures (msk, kafka-ec2).

rate      messages per second over all gateways (IoT Core allows 100 publishes/s per connection;
          two farm gateways share the load, so stay below ~180/s)
duration  seconds of publishing
mix       share of messages altered to test S2 (each altered message gets an expected outcome)
fault     action during the run: (name, start second, length in seconds)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class Scenario:
    name: str
    purpose: str
    rate: float
    duration: int
    duplicate_pct: float = 0.0  # resend the same event (QoS 1 retry): Silver must keep one copy
    out_of_range_pct: float = 0.0  # soil moisture 150 %: kept in Silver, measurement_valid = false
    bad_schema_pct: float = 0.0  # schema_version 9.9: Quarantine unsupported_schema_version
    mismatch_pct: float = 0.0  # payload claims the other farm: Quarantine ingest_client_mismatch
    security_probes: bool = False  # publish to another farm's topic, connect with a foreign client ID
    fault: Optional[Tuple[str, int, int]] = None
    drain_timeout: int = 600  # seconds to wait after the last publish for Bronze/Silver to catch up
    tags: Dict[str, str] = field(default_factory=dict)


SCENARIOS: Dict[str, Scenario] = {s.name: s for s in (
    Scenario("smoke", "End-to-end path works; verification data present", rate=5, duration=60),
    Scenario("steady", "Per-hop latency and resources at baseline load", rate=20, duration=600),
    Scenario("load-60", "Load step 1", rate=60, duration=300),
    Scenario("load-120", "Load step 2", rate=120, duration=300),
    Scenario("load-180", "Load step 3, near the 100 msg/s per IoT connection limit", rate=180, duration=180),
    Scenario("quality", "S2: dedup, out-of-range flags, Quarantine for bad schema and wrong source",
             rate=20, duration=180, duplicate_pct=5, out_of_range_pct=2, bad_schema_pct=1, mismatch_pct=1),
    Scenario("security", "IoT Policy blocks cross-farm publish and foreign client IDs; spoofed farm payloads quarantined by S2",
             rate=5, duration=60, mismatch_pct=10, security_probes=True),
    Scenario("s1-pause", "Stop S1 for 120 s: Kafka retains data, S1 catches up on restart, no record lost",
             rate=20, duration=360, fault=("stop-s1", 60, 120), drain_timeout=900),
    Scenario("broker-restart", "Restart a broker mid-run: MSK keeps a second broker, Kafka EC2 has one node",
             rate=20, duration=420, fault=("restart-broker", 120, 0), drain_timeout=1200),
)}

SUITE = ("smoke", "steady", "load-60", "load-120", "load-180", "quality", "security", "s1-pause", "broker-restart")
