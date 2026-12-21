"""Tool tests without a language model, including tenant isolation."""

from __future__ import annotations

import ast
import json

from agent.tools import TENANT_BY_FARM, TOOL_SCHEMAS, TenantTools

from conftest import find_reference


def leaked(result) -> bool:
    text = json.dumps(result, ensure_ascii=False, default=str)
    return "DT-CLA-02" in text or "DT-LVO-03" in text or "secret of farm 2" in text


def test_list_blocks_only_own_farm(tools):
    result = tools.list_blocks()
    assert [farm["farm_id"] for farm in result["farms"]] == ["DT-TMU-01"]
    blocks = result["farms"][0]["blocks"]
    assert len(blocks) == 7 and all(block["block_id"].startswith("DT-TMU-01-") for block in blocks)
    b01 = next(block for block in blocks if block["block_id"] == "DT-TMU-01-B01")
    assert b01["drought_threshold_pct"] == 28.0 and b01["waterlogging_threshold_pct"] == 48.0
    assert not leaked(result)


def test_block_status_reports_newest_hour_and_state(tools):
    result = tools.get_block_status("DT-TMU-01-B01")
    assert result["as_of"] == "2026-01-10T13:00+07:00"
    assert result["crop_stage"] == "flowering" and result["days_after_sowing"] == 37
    assert result["moisture_state"] == "dry" and result["soil_moisture_avg"] < 28
    assert [alert["alert_type"] for alert in result["alerts_last_24h"]] == ["drought_at_flowering"]
    assert result["soil_moisture_avg"] != 99.0  # the mistagged TEN-002 row is not read
    assert not leaked(result)


def test_foreign_and_unknown_blocks_are_forbidden(tools):
    for block in ("DT-CLA-02-B01", "DT-LVO-03-B01", "NOPE"):
        assert tools.call("get_block_status", {"block_id": block}) == {"error": "forbidden"}
        assert tools.call("get_hourly_history", {"block_id": block, "metric": "soil_moisture_avg"}) == {"error": "forbidden"}
        assert tools.call("get_alerts", {"block_id": block}) == {"error": "forbidden"}
        assert tools.call("lookup_protocol", {"block_id": block}) == {"error": "forbidden"}


def test_history_default_window_and_range(tools):
    result = tools.get_hourly_history("DT-TMU-01-B02", "soil_moisture_avg")
    assert result["summary"]["count"] == 24 and result["as_of"] == "2026-01-10T13:00+07:00"
    day = tools.get_hourly_history("DT-TMU-01-B02", "rain_sum_mm", start="2026-01-09", end="2026-01-09")
    assert day["summary"]["count"] == 24 and day["summary"]["max"] == 1.5
    assert tools.call("get_hourly_history", {"block_id": "DT-TMU-01-B02", "metric": "password"})["error"] == "bad_arguments"


def test_alerts_only_own_tenant(tools):
    result = tools.get_alerts()
    assert result["count"] == 2 and not leaked(result)
    assert [alert["block_id"] for alert in result["alerts"]] == ["DT-TMU-01-B01", "DT-TMU-01-B02"]  # newest first
    assert tools.get_alerts(alert_type="waterlogging")["count"] == 1
    assert tools.get_alerts(start="2026-01-08")["count"] == 1


def test_other_tenant_sees_only_its_data(lakehouse, reference_dir):
    other = TenantTools("TEN-002", storage_root=str(lakehouse), reference_dir=reference_dir)
    assert other.get_alerts()["alerts"][0]["message"] == "secret of farm 2"
    assert other.call("get_block_status", {"block_id": "DT-TMU-01-B01"}) == {"error": "forbidden"}
    assert other.get_block_status("DT-CLA-02-B01")["soil_moisture_avg"] == 50.0


def test_protocol_due_dates(tools):
    result = tools.lookup_protocol(activity_type="top_dressing", block_id="DT-TMU-01-B01")
    assert [step["due_date"] for step in result["steps"]] == ["2025-12-19", "2025-12-29"]  # sown 2025-12-04
    assert result["block"]["variety_code"] == "DH-1"
    assert tools.call("lookup_protocol", {"activity_type": "dancing"})["error"] == "bad_arguments"


def test_no_data_and_bad_calls(tools, reference_dir, tmp_path):
    empty = TenantTools("TEN-001", storage_root=str(tmp_path), reference_dir=reference_dir)
    assert empty.call("get_block_status", {"block_id": "DT-TMU-01-B01"})["error"] == "no_data"
    assert empty.get_alerts() == {"alerts": [], "count": 0}
    assert tools.call("drop_table", {}) == {"error": "unknown_tool", "tool": "drop_table"}
    assert tools.call("get_block_status", {"block_id": "DT-TMU-01-B01", "tenant_id": "TEN-002"})["error"] == "bad_arguments"
    # internal parameters cannot be set by the model
    assert tools.call("get_alerts", {"_as_of": "2030-01-01"})["count"] == 2


def test_schemas_have_no_tenant_parameter():
    for schema in TOOL_SCHEMAS:
        properties = schema["function"]["parameters"]["properties"]
        assert not any("tenant" in name for name in properties)
        assert schema["function"]["parameters"]["additionalProperties"] is False


def test_tenant_mapping_matches_spark_jobs():
    common = find_reference().parents[1] / "services" / "spark-jobs" / "common.py"
    tree = ast.parse(common.read_text(encoding="utf-8"))
    value = next(node.value for node in ast.walk(tree)
                 if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "TENANT_BY_FARM" for t in node.targets))
    assert ast.literal_eval(value) == TENANT_BY_FARM
