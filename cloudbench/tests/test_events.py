from datetime import datetime, timedelta, timezone

from cloudbench.events import build_plan, expected_counts
from cloudbench.scenarios import SCENARIOS, SUITE


def test_every_suite_scenario_builds_and_stays_under_iot_limits():
    for name in SUITE:
        scenario = SCENARIOS[name]
        assert scenario.rate / 2 < 100  # two gateways, 100 publishes/s per connection
        plan = build_plan(scenario, seed=1)
        originals = [m for m in plan if m.copy == 0]
        assert abs(len(plan) - scenario.rate * scenario.duration) <= 1
        assert plan[-1].at <= scenario.duration
        assert len({m.event_id for m in originals}) == len(originals)


def test_quality_mix_has_every_outcome():
    plan = build_plan(SCENARIOS["quality"], seed=11)
    counts = expected_counts(plan)
    assert set(counts) == {"silver", "silver_flagged", "quarantine:unsupported_schema_version",
                           "quarantine:ingest_client_mismatch"}
    flagged = [m for m in plan if m.expect == "silver_flagged"]
    assert flagged and all(m.topic == "soil-readings" and m.payload["soil_moisture_pct"] == 150.0 for m in flagged)
    copies = [m for m in plan if m.copy == 1]
    assert copies and all(any(o.event_id == c.event_id and o.copy == 0 for o in plan) for c in copies)


def test_event_time_follows_wall_clock():
    start = datetime(2026, 12, 13, 9, 0, tzinfo=timezone(timedelta(hours=7)))
    plan = build_plan(SCENARIOS["steady"], seed=2, start=start)
    last = max(datetime.fromisoformat(m.payload.get("measured_at") or m.payload.get("observed_at")
                                      or m.payload["performed_at"]) for m in plan)
    assert timedelta(seconds=590) <= last - start <= timedelta(seconds=601)


def test_plan_is_reproducible_per_seed():
    a = build_plan(SCENARIOS["smoke"], seed=9, start=datetime(2026, 12, 13, tzinfo=timezone.utc))
    b = build_plan(SCENARIOS["smoke"], seed=9, start=datetime(2026, 12, 13, tzinfo=timezone.utc))
    assert [m.event_id for m in a] == [m.event_id for m in b]
