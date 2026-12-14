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

Vòng đời đơn hàng:

    created --paid--> paid --shipped--> shipped
       |                |                  |
    cancelled        refunded <-----------refunded
                  (hoàn kho)          (KHÔNG tự hoàn kho)

Sự kiện đến SAI THỨ TỰ hoặc TRÙNG (khác event_id nhưng cùng ý nghĩa) được phân loại theo trạng thái
hiện tại của đơn (đọc dưới khóa FOR UPDATE nên các worker song song được tuần tự hóa theo từng đơn):
  - Đơn chưa tồn tại, hoặc chưa tới trạng thái tiền đề -> TransientError (ROLLBACK cả claim,
    broker giao lại sau khi sự kiện đi trước đã được xử lý; hết số lần giao lại thì vào DMQ, không mất).
  - Đơn ĐÃ ở trạng thái đích (hoặc đã đi qua nó)       -> no-op, vẫn ACCEPTED.
  - Chuyển trạng thái không bao giờ hợp lệ             -> PermanentError (vào DMQ để người xử lý).
"""
import os
import random
import time
from typing import NamedTuple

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


class PaidV1(EventData):
    order_id: OrderId
    amount: Money  # phải khớp orders.total (kiểm tra ở apply_paid)
    customer: str | None = None  # để notification không phải truy vấn DB


class ShippedV1(EventData):
    order_id: OrderId
    customer: str | None = None


class RefundedV1(EventData):
    order_id: OrderId  # hoàn toàn phần, không hoàn từng phần
    customer: str | None = None


CONTRACT = EventContract(CONSUMER, {
    ("created", 1): CreatedV1,
    ("cancelled", 1): CancelledV1,
    ("paid", 1): PaidV1,
    ("shipped", 1): ShippedV1,
    ("refunded", 1): RefundedV1,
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


# ---------- helper truy cập đơn / kho ----------

class OrderRow(NamedTuple):
    status: str
    product: str
    quantity: int
    total: object
    shipped: bool  # shipped_at IS NOT NULL: phân biệt "refunded từ paid" với "refunded từ shipped"


def lock_order(cur, order_id: str) -> OrderRow | None:
    """Đọc đơn và KHÓA hàng đó đến hết transaction. Hai worker xử lý hai sự kiện của cùng một đơn
    sẽ xếp hàng ở đây, nên quyết định chuyển trạng thái luôn dựa trên trạng thái mới nhất."""
    cur.execute(
        "SELECT status, product, quantity, total, shipped_at IS NOT NULL "
        "FROM orders WHERE order_id = %s FOR UPDATE",
        (order_id,))
    row = cur.fetchone()
    return OrderRow(*row) if row else None


# cột mốc thời gian tương ứng từng trạng thái đích (hằng số nội bộ, không nhận từ đầu vào)
_TS_COL = {"paid": "paid_at", "shipped": "shipped_at", "refunded": "refunded_at"}


def set_status(cur, order_id: str, status: str) -> None:
    ts = f", {_TS_COL[status]} = now()" if status in _TS_COL else ""
    cur.execute(f"UPDATE orders SET status = %s{ts}, updated_at = now() WHERE order_id = %s",
                (status, order_id))


def adjust_stock(cur, product: str, delta: int) -> None:
    cur.execute("UPDATE inventory SET stock = stock + %s WHERE product = %s", (delta, product))


def _not_yet(what: str, order_id: str, why: str) -> TransientError:
    return TransientError(f"{what} đơn {order_id}: {why} -> giao lại để chờ sự kiện đi trước")


# ---------- áp dụng từng loại sự kiện ----------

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
    adjust_stock(cur, d.product, -d.quantity)
    return f"XỬ LÝ đơn {d.order_id}: {d.quantity} x {d.product} = {d.total:,}đ (đã trừ kho)"


def apply_cancelled(cur, d: CancelledV1) -> str:
    o = lock_order(cur, d.order_id)
    if o is None:
        # 'cancelled' đến trước 'created'. TUYỆT ĐỐI không nuốt: nếu bỏ qua, 'created' đến sau sẽ
        # tạo ra một đơn đang hoạt động dù khách đã hủy.
        raise _not_yet("HỦY", d.order_id, "chưa có đơn (created có thể đến sau)")
    if o.status == "cancelled":
        return f"HỦY đơn {d.order_id}: đã hủy rồi -> bỏ qua"
    if o.status != "created":
        # đơn đã thanh toán thì không hủy mà phải hoàn tiền
        raise PermanentError(f"HỦY đơn {d.order_id}: đơn đã '{o.status}', không được hủy "
                             f"(đơn đã thanh toán phải dùng 'refunded')")
    set_status(cur, d.order_id, "cancelled")
    adjust_stock(cur, o.product, o.quantity)
    return f"HỦY đơn {d.order_id} -> hoàn {o.quantity} x {o.product} vào kho"


def apply_paid(cur, d: PaidV1) -> str:
    o = lock_order(cur, d.order_id)
    if o is None:
        raise _not_yet("THANH TOÁN", d.order_id, "chưa có đơn")
    if o.status in ("paid", "shipped", "refunded"):
        # refunded/shipped chỉ đạt được sau paid, nên đây chắc chắn là bản trùng/đến muộn
        return f"THANH TOÁN đơn {d.order_id}: đơn đã '{o.status}' -> bỏ qua"
    if o.status == "cancelled":
        raise PermanentError(f"THANH TOÁN đơn {d.order_id}: đơn đã hủy nhưng có tiền về "
                             f"({d.amount:,}đ) -> cần người xử lý/hoàn tiền thủ công")
    if d.amount != o.total:
        raise PermanentError(f"THANH TOÁN đơn {d.order_id}: số tiền {d.amount} khác tổng đơn {o.total}")
    set_status(cur, d.order_id, "paid")
    return f"THANH TOÁN đơn {d.order_id}: {d.amount:,}đ -> paid"


def apply_shipped(cur, d: ShippedV1) -> str:
    o = lock_order(cur, d.order_id)
    if o is None:
        raise _not_yet("GIAO HÀNG", d.order_id, "chưa có đơn")
    if o.status == "shipped":
        return f"GIAO HÀNG đơn {d.order_id}: đã giao rồi -> bỏ qua"
    if o.status == "refunded":
        if o.shipped:
            return f"GIAO HÀNG đơn {d.order_id}: bản trùng, đơn đã giao rồi mới hoàn -> bỏ qua"
        # đơn bị hoàn từ 'paid' (đã hoàn kho) rồi mới thấy 'shipped': kho có thể đã lệch
        raise PermanentError(f"GIAO HÀNG đơn {d.order_id}: đơn đã hoàn tiền từ 'paid' (đã hoàn kho) "
                             f"nhưng lại có sự kiện giao hàng -> cần đối soát kho thủ công")
    if o.status == "cancelled":
        raise PermanentError(f"GIAO HÀNG đơn {d.order_id}: đơn đã hủy")
    if o.status == "created":
        raise _not_yet("GIAO HÀNG", d.order_id, "đơn chưa thanh toán (paid có thể đến sau)")
    set_status(cur, d.order_id, "shipped")  # status == 'paid'
    return f"GIAO HÀNG đơn {d.order_id} -> shipped"


def apply_refunded(cur, d: RefundedV1) -> str:
    o = lock_order(cur, d.order_id)
    if o is None:
        raise _not_yet("HOÀN TIỀN", d.order_id, "chưa có đơn")
    if o.status == "refunded":
        return f"HOÀN TIỀN đơn {d.order_id}: đã hoàn rồi -> bỏ qua"
    if o.status == "cancelled":
        raise PermanentError(f"HOÀN TIỀN đơn {d.order_id}: đơn đã hủy, chưa từng thanh toán")
    if o.status == "created":
        raise _not_yet("HOÀN TIỀN", d.order_id, "đơn chưa thanh toán (paid có thể đến sau)")
    set_status(cur, d.order_id, "refunded")
    if o.status == "paid":  # hàng chưa giao -> hoàn kho
        adjust_stock(cur, o.product, o.quantity)
        return f"HOÀN TIỀN đơn {d.order_id} (từ paid) -> hoàn {o.quantity} x {o.product} vào kho"
    # status == 'shipped': hàng trả về là nghiệp vụ nhập kho riêng, ngoài phạm vi
    return f"HOÀN TIỀN đơn {d.order_id} (từ shipped) -> không tự hoàn kho"


APPLY = {
    "created": apply_created,
    "cancelled": apply_cancelled,
    "paid": apply_paid,
    "shipped": apply_shipped,
    "refunded": apply_refunded,
}


def handle(topic: str, payload: str) -> None:
    ev = CONTRACT.parse(topic, payload)  # PermanentError nếu sai hợp đồng

    time.sleep(1.5)  # giả lập thời gian xử lý, làm NGOÀI transaction để không giữ khóa DB lâu
    simulate_failure(ev.meta, "before")

    with db.transaction() as cur:
        if not db.claim_event(cur, CONSUMER, ev, WORKER):
            print(f"[{WORKER}] BỎ QUA sự kiện {ev.event_id} (đơn {ev.data.order_id}, "
                  f"{ev.event_type}): bản trùng, đã xử lý rồi")
            return  # vẫn ACCEPTED để broker xóa message trùng

        # TransientError/PermanentError ném từ đây -> ROLLBACK cả claim, nên lần giao lại
        # KHÔNG bị coi là "bản trùng"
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