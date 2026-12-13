"""Các hàm dùng chung: kết nối broker và vòng lặp consumer."""
import os

from solace.messaging.messaging_service import MessagingService
from solace.messaging.resources.queue import Queue
from solace.messaging.resources.topic_subscription import TopicSubscription
from solace.messaging.config.missing_resources_creation_configuration import (
    MissingResourcesCreationStrategy,
)
from solace.messaging.config.message_acknowledgement_configuration import Outcome
from solace.messaging.errors.pubsubplus_client_error import PubSubPlusClientError

from errors import PermanentError, TransientError


def build_service() -> MessagingService:
    """Tạo và kết nối MessagingService. Có thể đổi cấu hình qua biến môi trường."""
    props = {
        "solace.messaging.transport.host": os.getenv("SOLACE_HOST", "tcp://localhost:55555"),
        "solace.messaging.service.vpn-name": os.getenv("SOLACE_VPN", "default"),
        "solace.messaging.authentication.scheme.basic.username": os.getenv("SOLACE_USER", "admin"),
        "solace.messaging.authentication.scheme.basic.password": os.getenv("SOLACE_PASSWORD", "admin"),
    }
    service = MessagingService.builder().from_properties(props).build()
    service.connect()
    print(f"[OK] Đã kết nối broker {props['solace.messaging.transport.host']}")
    return service


def decode_payload(msg) -> str:
    """Lấy payload dạng text. Message không đọc được là lỗi vĩnh viễn."""
    payload = msg.get_payload_as_string()
    if payload is None:
        raw = msg.get_payload_as_bytes()
        if raw is None:
            raise PermanentError("Message không có payload")
        try:
            payload = raw.decode("utf-8")
        except UnicodeDecodeError as e:
            raise PermanentError(f"Payload không phải UTF-8: {e}") from e
    return payload


ORIGINAL_TOPIC_PROP = "x-original-topic"


def message_topic(msg) -> str:
    """Topic gốc của sự kiện. Message do dlq_tool replay được publish thẳng vào queue nên
    destination của nó là TÊN QUEUE; topic gốc nằm trong property x-original-topic."""
    try:
        original = msg.get_property(ORIGINAL_TOPIC_PROP)
    except Exception:
        original = None
    return original or msg.get_destination_name()


def process_message(receiver, msg, handle) -> None:
    """Gọi handle() rồi settle message theo kết quả:
        thành công          -> ACCEPTED (broker xóa message)
        TransientError      -> FAILED   (broker giao lại, vượt max redelivery thì vào DMQ)
        PermanentError      -> REJECTED (vào DMQ ngay)
        exception khác      -> FAILED   (coi là tạm thời; max redelivery sẽ chặn vòng lặp vô hạn)
    """
    topic = message_topic(msg)
    if msg.is_redelivered():
        print(f"[GIAO LẠI] {topic}")

    try:
        handle(topic, decode_payload(msg))
    except PermanentError as e:
        print(f"[REJECTED] {topic}: {e} -> chuyển DMQ")
        outcome = Outcome.REJECTED
    except TransientError as e:
        print(f"[FAILED] {topic}: {e} -> chờ broker giao lại")
        outcome = Outcome.FAILED
    except Exception as e:  # bug chưa lường trước (KeyError, TypeError...)
        print(f"[FAILED] {topic}: lỗi không lường trước {type(e).__name__}: {e} "
              f"-> coi là tạm thời")
        outcome = Outcome.FAILED
    else:
        outcome = Outcome.ACCEPTED

    receiver.settle(msg, outcome)


def run_consumer(queue_name: str, topics: list[str], handle, exclusive: bool = True) -> None:
    service = build_service()
    if exclusive:
        queue = Queue.durable_exclusive_queue(queue_name)
    else:
        queue = Queue.durable_non_exclusive_queue(queue_name)

    receiver = (
        service.create_persistent_message_receiver_builder()
        # Queue do setup_queues.py tạo và cấu hình (DMQ, max redelivery, TTL...), nên worker chỉ
        # BIND vào queue có sẵn. Nếu để CREATE_ON_START, API sẽ cố tạo queue với thuộc tính mặc
        # định của nó và báo ENDPOINT_PROPERTY_MISMATCH khi khác với queue đã tạo qua SEMP.
        .with_missing_resources_creation_strategy(MissingResourcesCreationStrategy.DO_NOT_CREATE)
        .with_message_client_acknowledgement()
        # Bắt buộc khai báo trước thì mới được settle FAILED / REJECTED
        .with_required_message_outcome_support(Outcome.FAILED, Outcome.REJECTED)
        .build(queue)
    )
    try:
        receiver.start()
    except PubSubPlusClientError as e:
        service.disconnect()
        raise SystemExit(f"[LỖI] Không bind được queue '{queue_name}': {e}\n"
                         f"      Đã chạy `python setup_queues.py` để tạo queue chưa?")

    for topic in topics:
        try:
            receiver.add_subscription(TopicSubscription.of(topic))
            print(f"[OK] Queue '{queue_name}' đã subscribe topic: {topic}")
        except Exception as e:
            print(f"[BỎ QUA] Không tự gắn được topic '{topic}' ({type(e).__name__}). "
                  f"Giả định đã gắn sẵn trong Broker Manager.")

    print("Đang chờ message... (Ctrl+C để dừng)")
    try:
        while True:
            msg = receiver.receive_message(timeout=5000)
            if msg is None:
                continue
            process_message(receiver, msg, handle)
    except KeyboardInterrupt:
        print("\nĐang dừng...")
    finally:
        receiver.terminate()
        service.disconnect()