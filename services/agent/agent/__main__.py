"""Command-line chat with the AgriStream assistant.

    cd services/agent
    python -m agent --farm DT-TMU-01                 # interactive
    python -m agent --farm DT-TMU-01 -q "Ô B03 có đang khô không?" --trace

The tenant comes from --farm or --tenant at start and cannot change during the session.
"""

from __future__ import annotations

import argparse
import json
import sys

from .loop import Assistant
from .tools import TENANT_BY_FARM, TenantTools, resolve_root


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m agent", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    who = parser.add_mutually_exclusive_group(required=True)
    who.add_argument("--farm", choices=sorted(TENANT_BY_FARM), help="farm of the user (its tenant is used)")
    who.add_argument("--tenant", choices=sorted(set(TENANT_BY_FARM.values())), help="tenant of the user")
    parser.add_argument("--storage-root", help="lakehouse root (default AGENT_STORAGE_ROOT or "
                                               "data/lakehouse-local-delta); local path or s3://bucket/prefix")
    parser.add_argument("--model", help="OpenAI model (default OPENAI_MODEL or gpt-4o-mini)")
    parser.add_argument("--today", help="date the assistant assumes, YYYY-MM-DD (default: today)")
    parser.add_argument("-q", "--question", help="ask one question and exit")
    parser.add_argument("--trace", action="store_true", help="print the tool calls and their results")
    return parser


def show_trace(turn) -> None:
    for item in turn.trace:
        result = json.dumps(item["result"], ensure_ascii=False, default=str)
        print(f"  · {item['tool']}({json.dumps(item['arguments'], ensure_ascii=False)}) -> "
              f"{result[:300]}{'…' if len(result) > 300 else ''}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    tenant = args.tenant or TENANT_BY_FARM[args.farm]
    tools = TenantTools(tenant, storage_root=args.storage_root)
    assistant = Assistant(tools, model=args.model, today=args.today)
    print(f"AgriStream assistant · tenant {tenant} · farms {', '.join(tools.farms)} · "
          f"lakehouse {resolve_root(args.storage_root)} · model {assistant.model}", file=sys.stderr)
    if args.question:
        turn = assistant.ask(args.question)
        if args.trace:
            show_trace(turn)
        print(turn.answer)
        return 0
    print("Nhập câu hỏi (Ctrl+D hoặc 'exit' để thoát).", file=sys.stderr)
    while True:
        try:
            question = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            print(file=sys.stderr)
            return 0
        if question.lower() in {"exit", "quit", "thoat", "thoát"}:
            return 0
        if not question:
            continue
        turn = assistant.ask(question)
        if args.trace:
            show_trace(turn)
        print(turn.answer, "\n")


if __name__ == "__main__":
    raise SystemExit(main())
