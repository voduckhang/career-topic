"""Order Processor: xử lý MỌI sự kiện đơn hàng (shop/orders/>).
Có thể chạy nhiều bản song song, broker sẽ chia đơn cho các worker.

Xử lý lỗi: handle() KHÔNG tự ack/nack, chỉ phân loại kết quả bằng exception:
  - return bình thường -> run_consumer settle ACCEPTED
  - TransientError     -> FAILED   (broker giao lại; vượt max redelivery thì vào DMQ)
  - PermanentError     -> REJECTED (vào DMQ ngay, không retry vô ích)

Hợp đồng sự kiện (contracts.py): envelope {event_id, event_type, schema_version, occurred_at, data, meta}.
Schema của "data" khai báo bằng pydantic bên dưới, đăng ký theo (event_type, schema_version).
Thêm sự kiện mới = thêm một lớp + một dòng trong CONTRACT + một hàm apply_*.

Idempotency (PostgreSQL): Solace là at-least-once nên cùng một sự kiện có thể đến nhiều lần,
kể cả ở NHIỀU worker khác nhau. Mỗi sự kiện được "xí chỗ" trong bảng event_ledger với khóa
(consumer, event_id), CÙNG transaction với việc ghi đơn và trừ/hoàn kho (xem db.py).
"""
import os
import random
import time

import db
from common import run_consumer
from contracts import EventContract, EventData, Money, OrderId
from pydantic import Field, StrictInt
from errors import PermanentError, TransientError

WORKER = f"worker-{os.getpid()}"
CONSUMER = db.ORDER_CONSUMER  # tên logic trong ledger, KHÔNG gắn với pid


# ---------- schema "data" (phần order_processor cần) ----------

class CreatedV1(EventData):
    order_id: OrderId
    product: str = Field(min_length=1)
    quantity: StrictInt = Field(gt=0)
    total: Money
    customer: str | None = None


class CancelledV1(EventData):
    order_id: OrderId


CONTRACT = EventContract(CONSUMER, {
    ("created", 1): CreatedV1,
    ("cancelled", 1): CancelledV1,
})


def simulate_failure(meta: dict, stage: str = "before") -> None:
    """Hook để thực hành. Publish với meta {"_simulate": ...}:
      "transient" -> luôn lỗi tạm thời (quan sát retry rồi rơi vào DMQ)
      "flaky"     -> 50% lỗi tạm thời (quan sát retry rồi thành công)
      "permanent" -> lỗi vĩnh viễn (vào DMQ ngay)
      "txn-flaky" -> 50% lỗi GIỮA transaction, sau khi đã ghi DB (quan sát ROLLBACK)
    Xóa hàm này khi lên production."""
    mode = meta.get("_simulate")
    if stage == "in_txn":
        if mode == "txn-flaky" and random.random() < 0.5:
            raise TransientError("Giả lập: lỗi GIỮA transaction, sau khi đã ghi DB -> ROLLBACK")
        return
    if mode == "transient":
        raise TransientError("Giả lập: downstream tạm thời không phản hồi")
    if mode == "flaky" and random.random() < 0.5:
        raise TransientError("Giả lập: downstream chập chờn")
    if mode == "permanent":
        raise PermanentError("Giả lập: dữ liệu đơn hàng không hợp lệ")


def apply_created(cur, d: CreatedV1) -> str:
    # quantity/total đã được schema kiểm tra (int > 0, số hữu hạn, không phải bool)
    # Sản phẩm lạ -> vi phạm khóa ngoại -> db.transaction() đổi thành PermanentError
    # Cùng order_id nhưng event_id khác (producer phát lại 'created') -> vi phạm PK orders -> cũng là lỗi
    # nghiệp vụ, vào DMQ thay vì bị nuốt âm thầm.
    cur.execute(
        "INSERT INTO orders (order_id, customer, product, quantity, total, status) "
        "VALUES (%s, %s, %s, %s, %s, 'created')",
        (d.order_id, d.customer, d.product, d.quantity, d.total))
    # Tồn kho về âm -> vi phạm CHECK (stock >= 0) -> PermanentError
    cur.execute("UPDATE inventory SET stock = stock - %s WHERE product = %s", (d.quantity, d.product))
    return f"XỬ LÝ đơn {d.order_id}: {d.quantity} x {d.product} = {d.total:,}đ (đã trừ kho)"


def apply_cancelled(cur, d: CancelledV1) -> str:
    # Chỉ hủy đơn đang ở trạng thái 'created'; RETURNING cho biết cần hoàn bao nhiêu
    cur.execute(
        "UPDATE orders SET status = 'cancelled', updated_at = now() "
        "WHERE order_id = %s AND status = 'created' RETURNING product, quantity",
        (d.order_id,))
    row = cur.fetchone()
    if row is None:
        return f"HỦY đơn {d.order_id}: không có đơn đang hoạt động -> không hoàn kho"
    product, qty = row
    cur.execute("UPDATE inventory SET stock = stock + %s WHERE product = %s", (qty, product))
    return f"HỦY đơn {d.order_id} -> hoàn {qty} x {product} vào kho"


APPLY = {"created": apply_created, "cancelled": apply_cancelled}


def handle(topic: str, payload: str) -> None:
    ev = CONTRACT.parse(topic, payload)  # PermanentError nếu sai hợp đồng

    time.sleep(1.5)  # giả lập thời gian xử lý, làm NGOÀI transaction để không giữ khóa DB lâu
    simulate_failure(ev.meta, "before")

    with db.transaction() as cur:
        if not db.claim_event(cur, CONSUMER, ev, WORKER):
            print(f"[{WORKER}] BỎ QUA sự kiện {ev.event_id} (đơn {ev.data.order_id}, "
                  f"{ev.event_type}): bản trùng, đã xử lý rồi")
            return  # vẫn ACCEPTED để broker xóa message trùng

        result = APPLY[ev.event_type](cur, ev.data)

        simulate_failure(ev.meta, "in_txn")  # lỗi ở đây -> ROLLBACK cả claim lẫn nghiệp vụ

    print(f"[{WORKER}] {result}")  # chỉ in SAU khi COMMIT thành công


if __name__ == "__main__":
    try:
        db.init_schema()
    except Exception as e:
        raise SystemExit(f"[LỖI] Không kết nối được PostgreSQL ({type(e).__name__}: {e})\n"
                         f"      Đã chạy container Postgres chưa? (xem hướng dẫn docker run)")
    print("[OK] PostgreSQL sẵn sàng")
    run_consumer("orders-queue", ["shop/orders/>"], handle, exclusive=False)