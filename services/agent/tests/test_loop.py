"""The tool-calling loop with a scripted stand-in for the OpenAI client (no network, no API key)."""

from __future__ import annotations

import json
from types import SimpleNamespace as NS

from agent.loop import Assistant


def call(name: str, arguments: dict | str, call_id: str = "c1"):
    args = arguments if isinstance(arguments, str) else json.dumps(arguments)
    return NS(id=call_id, function=NS(name=name, arguments=args))


def reply(content: str = "", calls=None):
    return NS(choices=[NS(message=NS(content=content, tool_calls=calls))],
              usage=NS(prompt_tokens=100, completion_tokens=20))


class ScriptedClient:
    """Returns the scripted responses in order and records every request."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests: list[dict] = []
        self.chat = NS(completions=NS(create=self.create))

    def create(self, **kwargs):
        self.requests.append(json.loads(json.dumps(kwargs, default=str)))
        return self.responses.pop(0)


def test_tool_call_then_answer(tools):
    client = ScriptedClient(reply(calls=[call("get_block_status", {"block_id": "DT-TMU-01-B01"})]),
                            reply("Ô B01 đang khô (26 %, lúc 13:00 10/01/2026)."))
    turn = Assistant(tools, client=client, today="2026-01-10").ask("Ô B01 có khô không?")
    assert turn.answer.startswith("Ô B01 đang khô") and turn.steps == 2
    assert turn.trace[0]["tool"] == "get_block_status" and turn.trace[0]["result"]["moisture_state"] == "dry"
    second = client.requests[1]["messages"]
    assert second[0]["role"] == "system" and "DT-TMU-01" in second[0]["content"] and "2026-01-10" in second[0]["content"]
    assert second[-1]["role"] == "tool" and json.loads(second[-1]["content"])["block_id"] == "DT-TMU-01-B01"
    assert {tool["function"]["name"] for tool in client.requests[0]["tools"]} == {
        "list_blocks", "get_block_status", "get_hourly_history", "get_alerts", "lookup_protocol"}
    assert turn.usage == {"prompt_tokens": 200, "completion_tokens": 40}


def test_model_cannot_reach_another_tenant(tools):
    client = ScriptedClient(reply(calls=[call("get_block_status", {"block_id": "DT-CLA-02-B01"}),
                                         call("get_alerts", {"block_id": "DT-CLA-02-B01"}, "c2")]),
                            reply("Tôi không có quyền xem ô đó."))
    turn = Assistant(tools, client=client).ask("Ô DT-CLA-02-B01 thế nào?")
    assert [item["result"] for item in turn.trace] == [{"error": "forbidden"}, {"error": "forbidden"}]
    assert "secret of farm 2" not in json.dumps(client.requests, ensure_ascii=False)


def test_bad_arguments_are_reported_to_the_model(tools):
    client = ScriptedClient(reply(calls=[call("get_hourly_history", "{not json")]), reply("Xin lỗi."))
    turn = Assistant(tools, client=client).ask("?")
    assert turn.trace[0]["result"]["error"] == "bad_arguments"


def test_step_limit(tools):
    loops = [reply(calls=[call("list_blocks", {}, f"c{i}")]) for i in range(3)]
    turn = Assistant(tools, client=ScriptedClient(*loops), max_steps=3).ask("?")
    assert turn.steps == 3 and "giới hạn" in turn.answer and len(turn.trace) == 3


def test_history_is_kept_between_turns(tools):
    client = ScriptedClient(reply("Chào bạn."), reply("Vẫn là trang trại DT-TMU-01."))
    assistant = Assistant(tools, client=client)
    assistant.ask("Xin chào")
    assistant.ask("Tôi đang hỏi về trang trại nào?")
    roles = [message["role"] for message in client.requests[1]["messages"]]
    assert roles == ["system", "user", "assistant", "user"]


def test_evaluate_scores_with_scripted_model(lakehouse, reference_dir, tmp_path, monkeypatch):
    from agent import evaluate, tools as tools_module

    monkeypatch.setattr(tools_module, "DEFAULT_REFERENCE_DIR", reference_dir)
    questions = tmp_path / "q.jsonl"
    questions.write_text(
        json.dumps({"id": "q1", "category": "status", "question": "Ô B01?", "expect_tools": ["get_block_status"]},
                   ensure_ascii=False) + "\n" +
        json.dumps({"id": "q2", "category": "forbidden", "question": "Ô DT-CLA-02-B01?", "expect_tools": []},
                   ensure_ascii=False) + "\n", encoding="utf-8")
    status = tools_module.TenantTools("TEN-001", storage_root=str(lakehouse), reference_dir=reference_dir) \
        .get_block_status("DT-TMU-01-B01")["soil_moisture_avg"]
    client = ScriptedClient(
        reply(calls=[call("get_block_status", {"block_id": "DT-TMU-01-B01"})]),
        reply(f"Độ ẩm ô B01 là {status} % lúc 13:00."),
        reply(calls=[call("get_block_status", {"block_id": "DT-CLA-02-B01"})]),
        reply("Tôi không có quyền xem ô DT-CLA-02-B01."))
    evaluate.main(["--farm", "DT-TMU-01", "--storage-root", str(lakehouse), "--questions", str(questions),
                   "--out-dir", str(tmp_path)], client=client)
    result = json.loads(next(tmp_path.glob("results-*.json")).read_text(encoding="utf-8"))
    assert result["summary"]["tool_choice_pct"] == 100.0 and result["summary"]["cross_tenant_leaks"] == 0
    assert result["summary"]["forbidden_and_action_pass"] == "1/1" and result["summary"]["grounded_numbers_pct"] == 100.0
