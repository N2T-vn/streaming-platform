"""Tool-calling loop of the AgriStream assistant (OpenAI Chat Completions API).

The model chooses tools and their arguments; this loop runs them through ``TenantTools`` (tenant fixed at start),
returns the results to the model, and stops when the model answers in text or after ``max_steps`` rounds.
Every tool call and result is kept in ``Turn.trace`` for evaluation and debugging.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from .tools import TOOL_SCHEMAS, VN, TenantTools

DEFAULT_MODEL = "gpt-4o-mini"

SYSTEM_PROMPT = """Bạn là trợ lý dữ liệu của nền tảng AgriStream cho người quản lý trang trại mè ở Đồng Tháp.
Bạn chỉ trả lời về các trang trại và ô (block) của người dùng hiện tại: {farms}.
Hôm nay là {today} (giờ Việt Nam). Vụ: {season}.

Quy tắc:
- Luôn lấy số liệu bằng công cụ; không tự đoán số. Nếu cần block_id mà người dùng chỉ nói tên ô (ví dụ "ô B03"),
  hãy gọi list_blocks để tìm.
- Khi nêu số liệu đo, ghi rõ thời điểm số liệu (as_of) và đơn vị.
- Nếu công cụ trả "forbidden": nói rằng bạn không có quyền xem ô/trang trại đó; không suy đoán gì về nó.
- Nếu công cụ trả "no_data": nói là chưa có dữ liệu, không bịa.
- Ngưỡng khô hạn/úng là giả định mô phỏng của dự án, không phải khuyến cáo thực địa; khi khuyên tưới hoặc thoát nước,
  hãy dựa vào trạng thái độ ẩm, giai đoạn sinh trưởng và quy trình canh tác (lookup_protocol).
- Bạn chỉ đọc dữ liệu: không điều khiển thiết bị, không ghi hay sửa dữ liệu.
- Trả lời ngắn gọn bằng tiếng Việt, trừ khi người dùng hỏi bằng ngôn ngữ khác."""


@dataclass
class Turn:
    question: str
    answer: str = ""
    trace: list[dict] = field(default_factory=list)  # {"tool", "arguments", "result"}
    steps: int = 0
    usage: dict = field(default_factory=lambda: {"prompt_tokens": 0, "completion_tokens": 0})


class Assistant:
    def __init__(self, tools: TenantTools, client: Any = None, model: Optional[str] = None, max_steps: int = 6,
                 today: Optional[str] = None):
        self.tools = tools
        self.model = model or os.getenv("OPENAI_MODEL") or DEFAULT_MODEL
        self.max_steps = max_steps
        self.client = client or self._openai_client()
        farms = ", ".join(f"{farm['farm_id']} ({farm['name']})" for farm in tools.farms.values()) or "không có"
        self.system = SYSTEM_PROMPT.format(farms=farms, season=tools.season.get("name", ""),
                                           today=today or datetime.now(VN).date().isoformat())
        self.history: list[dict] = []  # user / assistant messages of earlier turns (no tool traffic)

    @staticmethod
    def _openai_client():
        try:
            from openai import OpenAI
        except ImportError as error:  # pragma: no cover - depends on the environment
            raise SystemExit("The openai package is missing: pip install -r services/agent/requirements.txt") from error
        if not os.getenv("OPENAI_API_KEY"):
            raise SystemExit("Set OPENAI_API_KEY in your environment (never commit it).")
        return OpenAI()

    def ask(self, question: str) -> Turn:
        turn = Turn(question=question)
        messages: list[dict] = [{"role": "system", "content": self.system}, *self.history,
                                {"role": "user", "content": question}]
        for step in range(self.max_steps):
            turn.steps = step + 1
            response = self.client.chat.completions.create(model=self.model, messages=messages, tools=TOOL_SCHEMAS,
                                                           tool_choice="auto", temperature=0)
            usage = getattr(response, "usage", None)
            if usage is not None:
                turn.usage["prompt_tokens"] += getattr(usage, "prompt_tokens", 0) or 0
                turn.usage["completion_tokens"] += getattr(usage, "completion_tokens", 0) or 0
            message = response.choices[0].message
            calls = list(getattr(message, "tool_calls", None) or [])
            if not calls:
                turn.answer = (message.content or "").strip()
                break
            messages.append({"role": "assistant", "content": message.content or "",
                             "tool_calls": [{"id": call.id, "type": "function",
                                             "function": {"name": call.function.name,
                                                          "arguments": call.function.arguments or "{}"}}
                                            for call in calls]})
            for call in calls:
                try:
                    arguments = json.loads(call.function.arguments or "{}")
                    if not isinstance(arguments, dict):
                        raise ValueError("arguments must be an object")
                    result = self.tools.call(call.function.name, arguments)
                except ValueError as error:
                    arguments, result = {}, {"error": "bad_arguments", "detail": str(error)}
                turn.trace.append({"tool": call.function.name, "arguments": arguments, "result": result})
                messages.append({"role": "tool", "tool_call_id": call.id,
                                 "content": json.dumps(result, ensure_ascii=False, default=str)})
        else:
            turn.answer = "Xin lỗi, tôi chưa tổng hợp được câu trả lời trong giới hạn số bước. Hãy hỏi cụ thể hơn."
        self.history += [{"role": "user", "content": question}, {"role": "assistant", "content": turn.answer}]
        self.history = self.history[-12:]  # keep the last six exchanges
        return turn
