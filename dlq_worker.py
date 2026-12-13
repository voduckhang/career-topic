"""DMQ worker: đọc orders-dmq, lưu mỗi message vào bảng dead_letters (PostgreSQL), rồi mới ACK.

Thứ tự bắt buộc: INSERT -> COMMIT -> ACK. Worker chết giữa chừng thì message vẫn nằm trong DMQ và
được giao lại; ON CONFLICT (broker_message_id) DO NOTHING làm cho việc nhận lại không tạo dòng trùng.

Không tự ném message ra khỏi DMQ khi DB lỗi: settle FAILED (sau một khoảng nghỉ để không quay vòng).
Việc này đòi hỏi orders-dmq KHÔNG đặt max redelivery (hoặc để không giới hạn), nếu không broker sẽ xóa
message sau N lần FAILED. Kiểm tra trong setup_queues.py.

DMQ là queue exclusive (giống cách reconcile.py duyệt nó), nên chỉ chạy MỘT worker.
"""
import os
import time

import db
import dlq_store
from common import build_service, message_topic
from solace.messaging.config.message_acknowledgement_configuration import Outcome
from solace.messaging.config.missing_resources_creation_configuration import (
    MissingResourcesCreationStrategy,
)
from solace.messaging.errors.pubsubplus_client_error import PubSubPlusClientError
from solace.messaging.resources.queue import Queue

DMQ_NAME = os.getenv("DMQ_NAME", "orders-dmq")
RETRY_DELAY_S = 5
KNOWN_PROPS = ("x-replay-of", "x-original-topic")


def _call(obj, name, *args):
    """Gọi obj.name(*args). Method không tồn tại (tùy phiên bản API) hoặc lỗi thì trả None
    chứ không làm chết worker."""
    fn = getattr(obj, name, None)
    if fn is None:
        return None
    try:
        return fn(*args)
    except Exception:
        return None


_warned = False


def _warn_missing_once(msg) -> None:
    global _warned
    if _warned:
        return
    _warned = True
    optional = ("get_message_id", "get_property", "get_application_message_id", "is_redelivered")
    missing = [n for n in optional if not hasattr(msg, n)]
    if missing:
        print(f"[LƯU Ý] message của phiên bản API này không có: {', '.join(missing)}")


def extract(msg) -> dict:
    _warn_missing_once(msg)
    # Cùng thứ tự với common.decode_payload (string trước, bytes sau) để lưu ĐÚNG thứ mà
    # order_processor nhìn thấy. Với message dạng text, get_payload_as_bytes có thể trả về
    # dạng mã hóa thô của broker chứ không phải nội dung văn bản.
    text = _call(msg, "get_payload_as_string")
    if text is not None:
        payload = text.encode("utf-8")
    else:
        raw = _call(msg, "get_payload_as_bytes")
        payload = dlq_store.unwrap_sdt_text(bytes(raw)) if raw is not None else b""

    topic = message_topic(msg)
    app_id = _call(msg, "get_application_message_id") or None
    props = {k: v for k in KNOWN_PROPS if (v := _call(msg, "get_property", k)) is not None}
    return {
        "broker_message_id": dlq_store.dedupe_key(
            _call(msg, "get_message_id"), app_id, topic, payload, props.get("x-replay-of")),
        "application_message_id": app_id,
        "topic": topic,
        "payload": payload,
        "properties": props,
        "diagnosis": dlq_store.diagnose(topic, payload),
        "redelivered": bool(_call(msg, "is_redelivered")),
    }


def process(receiver, msg) -> None:
    try:
        rec = extract(msg)
        with db.transaction() as cur:
            is_new = dlq_store.save(cur, rec)
    except Exception as e:  # DB sập, bug... -> KHÔNG ACK, message vẫn an toàn trong DMQ
        print(f"[FAILED] không lưu được dead letter ({type(e).__name__}: {e}) "
              f"-> giữ trong DMQ, thử lại sau {RETRY_DELAY_S}s")
        time.sleep(RETRY_DELAY_S)
        receiver.settle(msg, Outcome.FAILED)
        return

    receiver.settle(msg, Outcome.ACCEPTED)  # chỉ ACK sau khi đã COMMIT
    label = "LƯU" if is_new else "BỎ QUA (đã lưu trước đó)"
    print(f"[{label}] {rec['topic']} app_id={rec['application_message_id']} "
          f"diagnosis={rec['diagnosis'] or '-'}")


def main() -> None:
    try:
        dlq_store.init_schema()
    except Exception as e:
        raise SystemExit(f"[LỖI] Không kết nối được PostgreSQL ({type(e).__name__}: {e})")

    service = build_service()
    receiver = (
        service.create_persistent_message_receiver_builder()
        .with_missing_resources_creation_strategy(MissingResourcesCreationStrategy.DO_NOT_CREATE)
        .with_message_client_acknowledgement()
        .with_required_message_outcome_support(Outcome.FAILED, Outcome.REJECTED)
        .build(Queue.durable_exclusive_queue(DMQ_NAME))
    )
    try:
        receiver.start()
    except PubSubPlusClientError as e:
        service.disconnect()
        raise SystemExit(f"[LỖI] Không bind được queue '{DMQ_NAME}': {e}\n"
                         f"      Đã chạy `python setup_queues.py` chưa? Có worker DMQ khác đang chạy không?")

    print(f"Đang đọc '{DMQ_NAME}' -> dead_letters... (Ctrl+C để dừng)")
    try:
        while True:
            msg = receiver.receive_message(timeout=5000)
            if msg is None:
                continue
            process(receiver, msg)
    except KeyboardInterrupt:
        print("\nĐang dừng...")
    finally:
        receiver.terminate()
        service.disconnect()


if __name__ == "__main__":
    main()