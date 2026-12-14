"""Notification Service: gửi thông báo cho khách khi có sự kiện đơn hàng (shop/orders/>).

Đây là consumer thứ HAI của cùng một sự kiện. Nó có queue riêng (notifications-queue)
nên nhận một BẢN SAO của mọi message, độc lập hoàn toàn với order_processor.py:
tốc độ xử lý, retry và DMQ đều riêng.

Có thể chạy nhiều bản song song: các worker CÙNG queue sẽ chia việc cho nhau,
còn worker khác queue thì mỗi bên nhận đủ một bản.

Quy ước lỗi giống order_processor.py (xem errors.py):
  return bình thường -> ACCEPTED | TransientError -> FAILED | PermanentError -> REJECTED

Hợp đồng: dùng chung envelope (contracts.py) nhưng schema "data" do service này TỰ khai báo
(cần tên khách, không cần quantity/total) và bỏ qua trường thừa.
"""
import os
import time

from common import run_consumer
from contracts import EventContract, EventData, Money, OrderId
from errors import PermanentError, TransientError
from pydantic import Field

WORKER = f"notify-{os.getpid()}"
CONSUMER = "notification"


class CreatedV1(EventData):
    order_id: OrderId
    customer: str = Field(min_length=1)
    product: str = Field(min_length=1)


class CancelledV1(EventData):
    order_id: OrderId
    customer: str = Field(min_length=1)


class PaidV1(EventData):
    order_id: OrderId
    customer: str = Field(min_length=1)  # sự kiện mang sẵn customer: không phải truy vấn DB
    amount: Money


class ShippedV1(EventData):
    order_id: OrderId
    customer: str = Field(min_length=1)


class RefundedV1(EventData):
    order_id: OrderId
    customer: str = Field(min_length=1)


CONTRACT = EventContract(CONSUMER, {
    ("created", 1): CreatedV1,
    ("cancelled", 1): CancelledV1,
    ("paid", 1): PaidV1,
    ("shipped", 1): ShippedV1,
    ("refunded", 1): RefundedV1,
})

# Chống gửi trùng (gửi thông báo 2 lần còn tệ hơn xử lý đơn 2 lần). Khóa là event_id.
# Giống bản cũ: chỉ sống trong 1 process, production cần lưu dùng chung (DB, bảng event_ledger
# với consumer='notification'). Lưu ý: gửi email là side effect ngoài transaction nên luôn là
# at-least-once; chọn "đánh dấu trước khi gửi" (có thể mất thông báo) hay "sau khi gửi" (có thể gửi 2 lần).
SENT: set[str] = set()


def simulate_failure(meta: dict) -> None:
    """Hook thực hành: publish với --scenario notify-down thì meta có
    "_simulate_notify": "transient". Chỉ service này đọc trường đó,
    nên order_processor vẫn xử lý bình thường. Xóa hàm này khi lên production."""
    if meta.get("_simulate_notify") == "transient":
        raise TransientError("Giả lập: cổng gửi email/SMS tạm thời không phản hồi")


def handle(topic: str, payload: str) -> None:
    ev = CONTRACT.parse(topic, payload)  # PermanentError nếu sai hợp đồng
    d = ev.data

    if ev.event_id in SENT:
        print(f"[{WORKER}] BỎ QUA đơn {d.order_id} ({ev.event_type}): đã gửi thông báo rồi")
        return

    time.sleep(0.5)  # giả lập gọi cổng gửi email (nhanh hơn order_processor 1.5s)
    simulate_failure(ev.meta)

    if ev.event_type == "created":
        print(f"[{WORKER}] EMAIL cho {d.customer}: đơn {d.order_id} "
              f"({d.product}) đã được ghi nhận")
    elif ev.event_type == "cancelled":
        print(f"[{WORKER}] EMAIL cho {d.customer}: đơn {d.order_id} đã bị hủy")
    elif ev.event_type == "paid":
        print(f"[{WORKER}] EMAIL cho {d.customer}: đã nhận thanh toán {d.amount:,}đ cho đơn {d.order_id}")
    elif ev.event_type == "shipped":
        print(f"[{WORKER}] EMAIL cho {d.customer}: đơn {d.order_id} đã được gửi đi")
    elif ev.event_type == "refunded":
        print(f"[{WORKER}] EMAIL cho {d.customer}: đơn {d.order_id} đã được hoàn tiền")

    SENT.add(ev.event_id)


if __name__ == "__main__":
    run_consumer("notifications-queue", ["shop/orders/>"], handle, exclusive=False)