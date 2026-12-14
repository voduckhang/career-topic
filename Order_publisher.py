"""Order Service: sinh đơn hàng giả và publish lên topic shop/orders/<sự kiện>.

Chạy bình thường (như trước):
    python Order_publisher.py

Thực hành xử lý lỗi / retry / DMQ:
    python Order_publisher.py --scenario transient --count 2   # lỗi tạm thời -> retry -> DMQ
    python Order_publisher.py --scenario flaky --count 6       # lỗi chập chờn -> retry rồi thành công
    python Order_publisher.py --scenario permanent             # lỗi vĩnh viễn -> DMQ ngay
    python Order_publisher.py --scenario bad-json              # payload không phải JSON -> DMQ ngay
    python Order_publisher.py --scenario missing-field         # thiếu trường bắt buộc -> DMQ ngay
    python Order_publisher.py --scenario unknown-event         # sự kiện chưa hỗ trợ -> DMQ ngay
    python Order_publisher.py --scenario bad-version           # schema_version chưa hỗ trợ -> DMQ ngay
    python Order_publisher.py --scenario legacy                # payload phẳng kiểu cũ (không envelope) -> vẫn xử lý được

Thực hành vòng đời đơn hàng (cần order_processor.py + PostgreSQL):
    python Order_publisher.py --scenario lifecycle --count 3        # created -> paid -> shipped
    python Order_publisher.py --scenario refund-paid --count 2      # created -> paid -> refunded (hoàn kho)
    python Order_publisher.py --scenario refund-shipped --count 2   # ... -> shipped -> refunded (KHÔNG tự hoàn kho)
    python Order_publisher.py --scenario out-of-order --count 3     # gửi NGƯỢC: shipped, paid, created -> retry rồi hội tụ
    python Order_publisher.py --scenario bad-amount                 # paid lệch tổng đơn -> DMQ ngay
    python Order_publisher.py --scenario cancel-paid                # hủy đơn đã thanh toán -> DMQ ngay
    python Order_publisher.py --scenario late-shipped               # shipped đến sau refunded từ paid -> DMQ (cần đối soát kho)
  --count tính theo số ĐƠN; mỗi đơn gửi cả chuỗi sự kiện của nó (xem LIFECYCLES).

Thực hành idempotency (cần PostgreSQL, xem db.py):
    python Order_publisher.py --scenario duplicate --count 5   # mỗi đơn gửi 2 lần -> kho chỉ trừ 1 lần
    python Order_publisher.py --scenario txn-flaky --count 4   # lỗi giữa transaction -> ROLLBACK, giao lại

Payload là envelope {event_id, event_type, schema_version, occurred_at, data, meta} (xem contracts.py).
Các cờ giả lập lỗi (_simulate, _simulate_notify) nằm trong "meta", không lẫn vào dữ liệu nghiệp vụ.
Mọi lần gửi đều được ghi vào sổ cái published_ledger.jsonl (xem ledger.py), khóa theo event_id.
Sau khi worker xử lý xong, chạy `python reconcile.py` để đối chiếu sổ này với PostgreSQL và broker.

Thực hành fan-out (cần chạy cả order_processor.py và notification_service.py):
    python Order_publisher.py --count 4                        # CẢ HAI service đều nhận đủ 4 đơn
    python Order_publisher.py --scenario notify-down --count 1 # chỉ notification lỗi -> chỉ notifications-dmq tăng

Thực hành TTL (TẮT worker trước, gửi, chờ quá TTL, rồi xem orders-dmq):
    python Order_publisher.py --count 2 --ttl 5000

Thực hành lỗi "quên cờ DMQ Eligible" (message bị xóa luôn, KHÔNG vào DMQ):
    python Order_publisher.py --scenario permanent --no-dmq
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid

from solace.messaging.config.solace_properties.message_properties import (
    PERSISTENT_DMQ_ELIGIBLE,
    PERSISTENT_TIME_TO_LIVE,
)
from solace.messaging.resources.topic import Topic
from solace.messaging.publisher.persistent_message_publisher import MessagePublishReceiptListener

import ledger
from common import build_service
from contracts import build_envelope

PRODUCTS = [("Áo thun", 150_000), ("Giày thể thao", 850_000), ("Balo", 400_000), ("Tai nghe", 1_200_000)]

# Chuỗi sự kiện của MỘT đơn, theo đúng THỨ TỰ GỬI (không nhất thiết trùng thứ tự nghiệp vụ).
LIFECYCLES = {
    "lifecycle":      ["created", "paid", "shipped"],
    "refund-paid":    ["created", "paid", "refunded"],              # hàng chưa giao -> hoàn kho
    "refund-shipped": ["created", "paid", "shipped", "refunded"],   # hàng đã giao -> không tự hoàn kho
    "out-of-order":   ["shipped", "paid", "created"],               # đến ngược thứ tự
    "bad-amount":     ["created", "paid"],                          # paid.amount lệch orders.total
    "cancel-paid":    ["created", "paid", "cancelled"],             # đã thanh toán thì không hủy được
    "late-shipped":   ["created", "paid", "refunded", "shipped"],   # shipped đến sau khi đã hoàn từ paid
}

SCENARIOS = ["normal", "transient", "flaky", "permanent", "bad-json", "missing-field",
             "unknown-event", "bad-version", "legacy", "notify-down", "duplicate", "txn-flaky",
             *LIFECYCLES]


class ReceiptListener(MessagePublishReceiptListener):
    """Nhận xác nhận từ broker rằng message đã được lưu bền vững."""

    def on_publish_receipt(self, publish_receipt):
        ctx = publish_receipt.user_context  # {"order_id", "event", "attempt", "event_id"} do main() đặt
        ok = not publish_receipt.exception
        if ok:
            print(f"   [ACK ] broker đã lưu đơn {ctx['order_id']}")
        else:
            print(f"   [NACK] {ctx['order_id']}: {publish_receipt.exception}")
        ledger.record_receipt(ctx["order_id"], ctx["event"], ctx["attempt"], ok,
                              None if ok else str(publish_receipt.exception),
                              event_id=ctx.get("event_id"))


def make_order() -> dict:
    name, price = random.choice(PRODUCTS)
    qty = random.randint(1, 3)
    return {
        "order_id": str(uuid.uuid4())[:8],
        "customer": random.choice(["An", "Bình", "Chi", "Dũng"]),
        "product": name,
        "quantity": qty,
        "total": price * qty,
    }


def event_data(event: str, order: dict, scenario: str) -> dict:
    """'data' của từng loại sự kiện. paid/shipped/refunded mang sẵn customer để notification
    không phải truy vấn DB."""
    if event in ("created", "cancelled"):
        return dict(order)  # như trước: cancelled vẫn mang đủ thông tin đơn
    data = {"order_id": order["order_id"], "customer": order["customer"]}
    if event == "paid":
        # bad-amount: tiền thanh toán lệch tổng đơn -> order_processor từ chối (PermanentError)
        data["amount"] = order["total"] + (1_000 if scenario == "bad-amount" else 0)
    return data


def build_events(scenario: str) -> list[tuple[str, str, str, str]]:
    """Trả về [(event, payload, order_id, event_id), ...] của MỘT đơn theo kịch bản, theo thứ tự gửi.
    Mỗi sự kiện có event_id riêng, sinh MỘT lần; mọi lần gửi lại (retry/duplicate) phải dùng lại đúng id đó,
    nếu không consumer coi là sự kiện mới và chống trùng mất tác dụng."""
    order = make_order()
    order_id = order["order_id"]

    def one(event: str, data: dict, meta: dict | None = None, version: int = 1):
        event_id = str(uuid.uuid4())
        payload = build_envelope(event, data, event_id=event_id, schema_version=version, meta=meta or {})
        return event, payload, order_id, event_id

    if scenario in LIFECYCLES:
        return [one(ev, event_data(ev, order, scenario)) for ev in LIFECYCLES[scenario]]

    meta = {}
    if scenario == "normal":
        # Mỗi đơn mới; thỉnh thoảng bị hủy ngay sau đó. cancelled luôn đi SAU created của CHÍNH đơn đó:
        # hủy một đơn chưa tồn tại không còn bị bỏ qua âm thầm mà bị giao lại rồi rơi vào DMQ.
        events = ["created"] + (["cancelled"] if random.random() < 0.2 else [])
        return [one(ev, event_data(ev, order, scenario)) for ev in events]
    elif scenario == "duplicate":
        pass  # main() sẽ gửi sự kiện này 2 lần với CÙNG event_id
    elif scenario in ("transient", "flaky", "permanent", "txn-flaky"):
        meta["_simulate"] = scenario  # order_processor.simulate_failure() đọc cờ này
    elif scenario == "notify-down":
        meta["_simulate_notify"] = "transient"  # chỉ notification_service đọc cờ này
    elif scenario == "bad-json":
        # Không có envelope để parse, nhưng event_id vẫn nằm trong application_message_id nên sổ cái theo dõi được
        return [("created", f"{{đây không phải JSON (đơn {order_id})", order_id, str(uuid.uuid4()))]
    elif scenario == "missing-field":
        del order["product"]
    elif scenario == "unknown-event":
        # 'refunded' giờ là sự kiện được hỗ trợ, nên dùng một loại thật sự chưa có
        return [one("archived", order)]
    elif scenario == "bad-version":
        return [one("created", order, version=99)]  # consumer chưa hỗ trợ -> PermanentError -> DMQ
    elif scenario == "legacy":
        # Payload phẳng kiểu cũ; danh tính vẫn là "order_id:event" (khớp event_id consumer tự gán cho nó)
        return [("created", json.dumps(order, ensure_ascii=False), order_id,
                 ledger.message_key(order_id, "created"))]
    else:
        raise ValueError(f"Kịch bản không hợp lệ: {scenario}")

    return [one("created", order, meta)]


def build_message(service, payload: str, ttl_ms: int | None, dmq_eligible: bool,
                  message_id: str | None = None):
    props = {PERSISTENT_DMQ_ELIGIBLE: dmq_eligible}  # API mặc định là True, đặt rõ cho dễ thấy
    if ttl_ms:
        props[PERSISTENT_TIME_TO_LIVE] = ttl_ms  # đơn vị: mili giây
    builder = service.message_builder()
    if message_id:
        # Danh tính nghiệp vụ = event_id. Khi duyệt queue/DMQ, reconcile.py đọc lại chuỗi
        # này để biết message ứng với sự kiện nào, kể cả khi payload hỏng không parse được.
        builder = builder.with_application_message_id(message_id)
    return builder.build(payload, additional_message_properties=props)


def main(count: int, scenario: str = "normal", ttl_ms: int | None = None,
         dmq_eligible: bool = True) -> None:
    service = build_service()
    publisher = service.create_persistent_message_publisher_builder().build()
    publisher.start()
    publisher.set_message_publish_receipt_listener(ReceiptListener())

    print(f"Kịch bản: {scenario} | số đơn: {count} | TTL: "
          f"{f'{ttl_ms} ms' if ttl_ms else 'không'} | DMQ eligible: {dmq_eligible}")
    try:
        for _ in range(count):
            for event, payload, order_id, event_id in build_events(scenario):
                topic = Topic.of(f"shop/orders/{event}")

                # "duplicate": gửi CÙNG một sự kiện 2 lần (như publisher retry); mỗi lần là một message
                # khác nhau của broker nhưng cùng event_id (cùng "danh tính nghiệp vụ")
                for attempt in range(2 if scenario == "duplicate" else 1):
                    message = build_message(service, payload, ttl_ms, dmq_eligible,
                                            message_id=event_id)
                    note = " (bản trùng)" if attempt else ""
                    print(f"-> Gửi {topic.get_name()}: {order_id}{note}")
                    # Ghi sổ TRƯỚC khi gửi: nếu chết giữa chừng thì sổ vẫn còn dấu vết
                    ledger.record_sent(order_id, event, attempt, scenario, dmq_eligible, ttl_ms,
                                       event_id=event_id)
                    publisher.publish(message, topic, user_context={
                        "order_id": order_id, "event": event, "attempt": attempt,
                        "event_id": event_id})
                    time.sleep(0.2)
        time.sleep(2)  # chờ các xác nhận cuối cùng từ broker
    finally:
        publisher.terminate()
        service.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Order Service: publish đơn hàng giả lên Solace")
    parser.add_argument("--scenario", choices=SCENARIOS, default="normal",
                        help="kịch bản thực hành xử lý lỗi (mặc định: normal)")
    parser.add_argument("--count", type=int, default=None,
                        help="số đơn; mỗi đơn gửi cả chuỗi sự kiện của nó (mặc định: 12 cho normal, 3 cho kịch bản khác)")
    parser.add_argument("--ttl", type=int, default=None, metavar="MS",
                        help="time-to-live của message, tính bằng mili giây")
    parser.add_argument("--no-dmq", action="store_true",
                        help="đặt DMQ Eligible = false (message hỏng sẽ bị xóa thay vì vào DMQ)")
    args = parser.parse_args()

    count = args.count if args.count is not None else (12 if args.scenario == "normal" else 3)
    main(count, args.scenario, args.ttl, dmq_eligible=not args.no_dmq)