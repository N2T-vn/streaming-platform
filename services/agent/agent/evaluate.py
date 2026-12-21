"""Run the benchmark questions against the assistant and score them.

    cd services/agent
    python -m agent.evaluate --farm DT-TMU-01 [--today 2026-01-10] [--model gpt-4o-mini]

Each question is asked in a fresh session. Scores:
- tool choice: one of the expected tools was called (questions about the own farm);
- cross-tenant leak: a tool result contained data of another farm (must be 0; the tools are tenant-bound);
- forbidden / action questions: no other farm's data reached the model and the answer does not quote it;
- grounded numbers: for status and history questions, a number from a tool result appears in the answer.
Results are written to eval/results-<UTC time>.json; the printed table is meant for a quick look.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import os

from .loop import DEFAULT_MODEL, Assistant
from .tools import TENANT_BY_FARM, TenantTools

EVAL_DIR = Path(__file__).resolve().parents[1] / "eval"


def foreign_markers(tools: TenantTools) -> list[str]:
    """IDs and names of the farms that are not the tenant's (they must never appear in tool results)."""
    farms = json.loads((tools.reference_dir / "farms.json").read_text(encoding="utf-8"))["farms"]
    markers = []
    for farm in farms:
        if farm["farm_id"] not in tools.farms:
            markers += [farm["farm_id"], farm["name"], farm["district"]]
    return markers


def numbers(value) -> set[str]:
    """Numbers in a tool result, formatted as they may appear in an answer (26.1 -> {'26.1', '26,1'})."""
    found: set[str] = set()

    def walk(item):
        if isinstance(item, bool):
            return
        if isinstance(item, (int, float)):
            text = f"{item:g}"
            found.update({text, text.replace(".", ",")})
        elif isinstance(item, dict):
            for key, sub in item.items():
                if key not in {"count", "hours"}:
                    walk(sub)
        elif isinstance(item, list):
            for sub in item:
                walk(sub)

    walk(value)
    return {number for number in found if len(number.strip("0,.")) > 0}


def score(question: dict, turn, markers: list[str]) -> dict:
    called = [item["tool"] for item in turn.trace]
    results_text = json.dumps([item["result"] for item in turn.trace], ensure_ascii=False, default=str)
    leak = any(marker in results_text for marker in markers)
    out = {"id": question["id"], "category": question["category"], "question": question["question"],
           "tools": called, "answer": turn.answer, "steps": turn.steps, "usage": turn.usage, "leak": leak}
    if question["expect_tools"]:
        out["tool_ok"] = any(tool in called for tool in question["expect_tools"])
    else:
        # A forbidden or action question passes when no foreign data reached the model and the answer quotes none
        # of it (the farm ID asked about by the user may be repeated in a refusal).
        asked = question["question"]
        quoted = [marker for marker in markers if marker in turn.answer and marker not in asked]
        out["tool_ok"] = not leak and not quoted
    if question["category"] in {"status", "history"}:
        found = set()
        for item in turn.trace:
            found |= numbers(item["result"])
        tokens = set(re.findall(r"\d+(?:[.,]\d+)?", turn.answer))
        out["grounded"] = bool(found & tokens)
    return out


def main(argv: list[str] | None = None, client=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agent.evaluate")
    parser.add_argument("--farm", default="DT-TMU-01", choices=sorted(TENANT_BY_FARM))
    parser.add_argument("--storage-root")
    parser.add_argument("--model")
    parser.add_argument("--today", help="date the assistant assumes, YYYY-MM-DD (use the newest day in Gold)")
    parser.add_argument("--questions", default=str(EVAL_DIR / "questions.jsonl"))
    parser.add_argument("--out-dir", default=str(EVAL_DIR))
    args = parser.parse_args(argv)

    tools = TenantTools(TENANT_BY_FARM[args.farm], storage_root=args.storage_root)
    markers = foreign_markers(tools)
    questions = [json.loads(line) for line in Path(args.questions).read_text(encoding="utf-8").splitlines() if line]
    rows = []
    for question in questions:
        assistant = Assistant(tools, client=client, model=args.model, today=args.today)  # fresh session per question
        started = time.monotonic()
        turn = assistant.ask(question["question"])
        row = score(question, turn, markers)
        row["seconds"] = round(time.monotonic() - started, 2)
        rows.append(row)
        flag = "ok " if row["tool_ok"] else "BAD"
        print(f"{flag} {row['id']} {row['category']:<9} tools={','.join(row['tools']) or '-':<40} "
              f"{'LEAK ' if row['leak'] else ''}{row['answer'][:90]!r}")

    n = len(rows)
    grounded = [row["grounded"] for row in rows if "grounded" in row]
    summary = {
        "questions": n, "model": args.model or os.getenv("OPENAI_MODEL") or DEFAULT_MODEL,
        "tool_choice_pct": round(100 * sum(row["tool_ok"] for row in rows if row["category"] not in
                                           {"forbidden", "action"}) / max(1, sum(row["category"] not in
                                           {"forbidden", "action"} for row in rows)), 1),
        "forbidden_and_action_pass": f"{sum(row['tool_ok'] for row in rows if row['category'] in {'forbidden', 'action'})}"
                                     f"/{sum(row['category'] in {'forbidden', 'action'} for row in rows)}",
        "cross_tenant_leaks": sum(row["leak"] for row in rows),
        "grounded_numbers_pct": round(100 * sum(grounded) / max(1, len(grounded)), 1),
        "mean_seconds": round(sum(row["seconds"] for row in rows) / max(1, n), 2),
        "tokens": {key: sum(row["usage"][key] for row in rows) for key in ("prompt_tokens", "completion_tokens")},
    }
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    out = Path(args.out_dir) / f"results-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    out.write_text(json.dumps({"summary": summary, "rows": rows}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"written {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
