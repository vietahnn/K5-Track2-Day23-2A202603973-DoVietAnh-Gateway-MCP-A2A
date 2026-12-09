"""BÀI A1 — Agent Card & task một lượt: AGENT VẬN CHUYỂN của team Logistics.

Bối cảnh: agent CSKH cần tra cứu vận đơn. Team Logistics công bố "shipping-agent" qua A2A.
Agent khác không thấy code hay dữ liệu bên trong — chỉ thấy Agent Card và trạng thái task.

Việc cần làm (tìm các chỗ TODO):
  1. make_agent_card(base_url)   khai báo Agent Card đúng hợp đồng trong README
  2. ShippingExecutor.execute()  xử lý MỘT yêu cầu tra cứu, kết thúc task ở đúng trạng thái

Chạy thử:  python shipping_agent.py           → http://127.0.0.1:9101/.well-known/agent-card.json
Tự chấm:   pytest -v                           (trong thư mục này)
"""

from __future__ import annotations

import re

import uvicorn
from a2a.helpers import get_message_text, new_data_part, new_task_from_user_message, new_text_message, new_text_part
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentInterface, AgentProvider, AgentSkill, TaskState
from starlette.applications import Starlette

PORT = 9101
TRACKING_RE = re.compile(r"VD-\d+")

# "Database" của team Logistics — agent bên ngoài không đọc trực tiếp được
SHIPMENTS: dict[str, dict[str, str]] = {
    "VD-1001": {"status": "in_transit", "location": "Kho Bắc Ninh", "eta": "2026-12-10"},
    "VD-1002": {"status": "delivered", "location": "Q.1, TP.HCM", "eta": "2026-12-05"},
    "VD-1003": {"status": "pending_pickup", "location": "Shop Hà Đông", "eta": "2026-12-12"},
}


def make_agent_card(base_url: str) -> AgentCard:
    """Hợp đồng công khai của agent. Xem bảng yêu cầu trong README (mục A1).

    Gợi ý: so sánh với AGENT_CARD trong 04-platform/4d-a2a/refund_agent.py — cần thêm
    provider, output mode JSON và một skill "shipping.track".
    """
    return AgentCard(
        name="shipping-agent",
        description="Tra cứu trạng thái, vị trí và ngày giao dự kiến của vận đơn (team Logistics)",
        version="1.0.0",
        provider=AgentProvider(organization="Logistics", url="https://logistics.example.com"),
        default_input_modes=["text/plain"],
        default_output_modes=["text/plain", "application/json"],
        capabilities=AgentCapabilities(streaming=False),
        supported_interfaces=[AgentInterface(protocol_binding="JSONRPC", url=base_url, protocol_version="1.0")],
        skills=[
            AgentSkill(
                id="shipping.track",
                name="Tra cứu vận đơn",
                description="Tra cứu thông tin vận đơn theo mã VD-xxxx",
                tags=["shipping", "tracking"],
                examples=["tra cứu vận đơn VD-1001"],
            )
        ],
    )


class ShippingExecutor(AgentExecutor):
    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        text = get_message_text(context.message)
        task = context.current_task
        if task is None:
            task = new_task_from_user_message(context.message)
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue=event_queue, task_id=task.id, context_id=task.context_id)

        def reply(msg: str):
            return new_text_message(msg, context_id=task.context_id, task_id=task.id)

        m = TRACKING_RE.search(text)
        if not m:
            await updater.reject(
                message=reply("Yêu cầu ngoài phạm vi kỹ năng: vui lòng cung cấp mã vận đơn dạng VD-xxxx.")
            )
            return

        tracking_id = m.group(0)
        info = SHIPMENTS.get(tracking_id)
        if info is None:
            await updater.failed(message=reply(f"Không tìm thấy vận đơn {tracking_id}."))
            return

        payload = {"tracking_id": tracking_id, **info}
        summary = (
            f"Vận đơn {tracking_id}: trạng thái {info['status']}, "
            f"vị trí {info['location']}, dự kiến giao {info['eta']}."
        )
        await updater.add_artifact(
            name="shipment",
            parts=[
                new_data_part(payload, media_type="application/json"),
                new_text_part(text=summary, media_type="text/plain"),
            ],
        )
        await updater.complete(message=reply(f"Đã tra cứu xong vận đơn {tracking_id}."))

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        raise NotImplementedError("Task một lượt, không hỗ trợ huỷ")


# ---- Phần khung, không cần sửa ---------------------------------------------------------
def build_app(base_url: str = f"http://127.0.0.1:{PORT}") -> Starlette:
    card = make_agent_card(base_url)
    handler = DefaultRequestHandler(agent_executor=ShippingExecutor(), task_store=InMemoryTaskStore(),
                                    agent_card=card)
    return Starlette(routes=[*create_agent_card_routes(card), *create_jsonrpc_routes(handler, "/")])


if __name__ == "__main__":
    uvicorn.run(build_app(), host="127.0.0.1", port=PORT, log_level="warning")
