"""BÀI R2 — Idempotency ledger: hoàn tiền ĐÚNG MỘT LẦN dù worker chết và retry.

Journal của R1 còn một kẽ hở: worker chết SAU khi gọi API nhưng TRƯỚC khi ghi journal
→ retry gọi API lần nữa. Idempotency key của API chỉ che được trong 24 giờ (xem
04-platform/4e-durable-runtime/idempotency_demo.py, kịch bản C).

Lời giải của nền tảng — sổ ledger bền, không hết hạn:
  1. Ghi Ý ĐỊNH (status = pending + payload) TRƯỚC khi gọi API
  2. Gọi API với idempotency key (= mã tham chiếu của mình)
  3. Ghi KẾT QUẢ (status = done)
  Retry gặp pending → ĐỐI SOÁT với API (find_by_reference) trước khi gọi lại.
  Cùng key nhưng payload khác → IdempotencyConflict (giống Stripe trả lỗi 400).

Việc cần làm (tìm TODO): make_key, Ledger (get / put_pending / mark_done), issue_refund_once.

Tự chấm:  pytest -v
"""

from __future__ import annotations

import json
import sqlite3

HOUR = 3600


# ---- API thanh toán bên ngoài (đã viết sẵn, giống demo 4e) ----------------------------
class PaymentAPI:
    KEY_TTL = 24 * HOUR  # API chỉ nhớ idempotency key trong 24 giờ

    def __init__(self) -> None:
        self.refunds: list[dict] = []  # tiền thật đã rời khỏi công ty
        self._keys: dict[str, tuple[dict, float]] = {}

    def refund(self, order_id: str, amount: int, now: float, idempotency_key: str | None = None) -> dict:
        if idempotency_key:
            seen = self._keys.get(idempotency_key)
            if seen and now - seen[1] < self.KEY_TTL:
                return seen[0]
        record = {"id": f"re_{len(self.refunds) + 1}", "order_id": order_id, "amount": amount,
                  "reference": idempotency_key}
        self.refunds.append(record)
        if idempotency_key:
            self._keys[idempotency_key] = (record, now)
        return record

    def find_by_reference(self, reference: str) -> dict | None:
        """Tra giao dịch theo mã tham chiếu — không hết hạn (dùng để đối soát)."""
        return next((r for r in self.refunds if r["reference"] == reference), None)


class IdempotencyConflict(Exception):
    """Cùng idempotency key nhưng nội dung yêu cầu khác lần trước."""


def make_key(workflow_id: str, step: str) -> str:
    """Key TẤT ĐỊNH cho một bước của một workflow: retry phải ra đúng key cũ.
    (Đừng dùng uuid4() hay thời gian — mỗi lần retry sẽ ra key mới.)"""
    return f"{workflow_id}:{step}"


class Ledger:
    def __init__(self, db_path: str) -> None:
        self._db = sqlite3.connect(db_path)
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS ledger (
                key TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                result TEXT
            )
            """
        )
        self._db.commit()

    def get(self, key: str) -> dict | None:
        """None nếu chưa có key; ngược lại {"payload": dict, "status": "pending"|"done", "result": dict|None}."""
        row = self._db.execute(
            "SELECT payload, status, result FROM ledger WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            return None
        payload_json, status, result_json = row
        return {
            "payload": json.loads(payload_json),
            "status": status,
            "result": json.loads(result_json) if result_json is not None else None,
        }

    def put_pending(self, key: str, payload: dict) -> None:
        """Ghi ý định: dòng mới với status 'pending'. Nhớ commit()."""
        self._db.execute(
            "INSERT INTO ledger (key, payload, status, result) VALUES (?, ?, 'pending', NULL)",
            (key, json.dumps(payload, sort_keys=True)),
        )
        self._db.commit()

    def mark_done(self, key: str, result: dict) -> None:
        """Chuyển dòng sang 'done' và lưu kết quả. Nhớ commit()."""
        self._db.execute(
            "UPDATE ledger SET status = 'done', result = ? WHERE key = ?",
            (json.dumps(result), key),
        )
        self._db.commit()

    def close(self) -> None:
        self._db.close()


def issue_refund_once(ledger: Ledger, api: PaymentAPI, key: str, order_id: str, amount: int,
                      now: float) -> dict:
    """Hoàn tiền đúng một lần cho `key`, kể cả khi bị gọi lại nhiều lần / sau khi worker chết.

    payload = {"order_id": order_id, "amount": amount}
      - Ledger chưa có key  → put_pending(key, payload)  →  gọi API  →  mark_done
      - Có key, payload khác → raise IdempotencyConflict
      - Có key, status done  → trả result đã lưu, KHÔNG gọi API
      - Có key, status pending (lần trước chết giữa chừng):
            api.find_by_reference(key) thấy → mark_done rồi trả về
            không thấy                     → gọi API rồi mark_done
    Luôn truyền idempotency_key=key khi gọi api.refund(...).
    """
    payload = {"order_id": order_id, "amount": amount}
    row = ledger.get(key)
    if row is not None:
        if row["payload"] != payload:
            raise IdempotencyConflict(f"Key {key!r} đã tồn tại với payload khác: {row['payload']} != {payload}")
        if row["status"] == "done":
            return row["result"]
        found = api.find_by_reference(key)
        if found is not None:
            ledger.mark_done(key, found)
            return found
    else:
        ledger.put_pending(key, payload)

    result = api.refund(order_id, amount, now=now, idempotency_key=key)
    ledger.mark_done(key, result)
    return result
