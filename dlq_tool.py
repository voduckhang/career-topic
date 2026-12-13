"""Công cụ cho người vận hành dead letter.

    python dlq_tool.py list [--status open|replayed|discarded]
    python dlq_tool.py show 12
    python dlq_tool.py replay 12            # đẩy lại một message về orders-queue
    python dlq_tool.py replay --all-open
    python dlq_tool.py discard 12 --reason "đơn test, bỏ"
    python dlq_tool.py rediagnose           # chẩn đoán lại các dòng open sau khi deploy schema mới

Replay KHÔNG publish lại lên shop/orders/..., nếu không notifications-queue cũng nhận thêm một bản
và khách bị gửi email hai lần. API Python của Solace không cho publish thẳng vào queue (publish() chỉ
nhận Topic), nên replay publish lên topic RIÊNG dlq/replay/orders/<event>; chỉ orders-queue subscribe
topic này, notifications-queue thì không.

YÊU CẦU: thêm subscription `dlq/replay/orders/>` cho orders-queue (Broker Manager hoặc setup_queues.py)
TRƯỚC khi replay. Nếu thiếu, broker có thể nhận message rồi bỏ đi vì không queue nào khớp, và dòng bị
đánh dấu 'replayed' oan (reconcile.py sẽ báo MISSING).

Topic gốc được gắn vào property x-original-topic (xem common.message_topic).
application_message_id được GIỮ NGUYÊN để reconcile.py còn lần theo.
"""
import argparse
import json
import sys

import dlq_store as store

REPLAY_TOPIC_PREFIX = "dlq/replay/orders"
ACK_TIMEOUT_MS = 10000


class Replayer:
    """Gọi như hàm: replayer(row) publish một dead letter và chờ broker xác nhận (lỗi thì ném exception)."""

    def __init__(self):
        from common import build_service

        self.service = build_service()
        self.publisher = self.service.create_persistent_message_publisher_builder().build()
        self.publisher.start()

    def __call__(self, row: dict) -> None:
        builder = self.service.message_builder()
        if row["application_message_id"]:
            builder = builder.with_application_message_id(row["application_message_id"])
        # Bản replay PHẢI DMQ-eligible (cùng cách Order_publisher.build_message làm): nếu không mà
        # nó chết lần nữa thì broker XÓA nó thay vì đưa vào DMQ, tức là mất dữ liệu.
        builder = (builder.with_property("x-original-topic", row["topic"])
                          .with_property("x-replay-of", str(row["id"])))
        try:
            payload = row["payload"].decode("utf-8")   # giữ kiểu text như bản gốc
        except UnicodeDecodeError:
            payload = row["payload"]
        from solace.messaging.config.solace_properties.message_properties import (
            PERSISTENT_DMQ_ELIGIBLE,
        )
        from solace.messaging.resources.topic import Topic
        event = row["topic"].split("/")[-1]
        destination = Topic.of(f"{REPLAY_TOPIC_PREFIX}/{event}")
        message = builder.build(payload, additional_message_properties={PERSISTENT_DMQ_ELIGIBLE: True})
        self.publisher.publish_await_acknowledgement(message, destination, ACK_TIMEOUT_MS)

    def close(self) -> None:
        try:
            self.publisher.terminate()
        finally:
            self.service.disconnect()


def cmd_list(args) -> int:
    rows = store.list_rows(args.status)
    if not rows:
        print("Không có dead letter nào.")
        return 0
    print(f"{'ID':>5}  {'STATUS':<10} {'TOPIC':<24} {'APP_MESSAGE_ID':<28} CHẨN ĐOÁN")
    for r in rows:
        print(f"{r['id']:>5}  {r['status']:<10} {r['topic']:<24} "
              f"{(r['application_message_id'] or '-'):<28} {r['diagnosis'] or '-'}")
    return 0


def cmd_show(args) -> int:
    r = store.get_row(args.id)
    if r is None:
        print(f"Không có dead letter #{args.id}")
        return 1
    for k in store.COLS:
        if k == "payload":
            continue
        v = json.dumps(r[k], ensure_ascii=False, default=str) if k == "properties" else r[k]
        print(f"{k:<24}{v}")
    print("payload:")
    print(r["payload"].decode("utf-8", errors="replace"))
    return 0


def cmd_replay(args) -> int:
    if args.all_open == (args.id is not None):
        print("Chọn đúng một: <id> hoặc --all-open")
        return 1
    ids = [r["id"] for r in store.list_rows(store.OPEN)] if args.all_open else [args.id]
    if not ids:
        print("Không có dead letter nào đang 'open'.")
        return 0

    replayer = Replayer()
    bad = 0
    try:
        for dl_id in ids:
            try:
                result = store.replay_one(dl_id, replayer, force=args.force)
            except Exception as e:  # publish lỗi/NACK: dòng vẫn 'open'
                print(f"#{dl_id}: LỖI {type(e).__name__}: {e} (vẫn 'open')")
                bad += 1
                continue
            if result == "replayed":
                print(f"#{dl_id}: đã replay qua topic {REPLAY_TOPIC_PREFIX}/...")
            elif result == "blocked":
                print(f"#{dl_id}: KHÔNG replay, dữ liệu hỏng nên sẽ lại vào DMQ. "
                      f"Xem `show {dl_id}`, discard, hoặc dùng --force")
                bad += 1
            else:
                print(f"#{dl_id}: bỏ qua (không còn 'open' hoặc đang được xử lý ở nơi khác)")
    finally:
        replayer.close()
    return 1 if bad else 0


def cmd_discard(args) -> int:
    if store.discard_one(args.id, args.reason):
        print(f"#{args.id}: đã discard (payload vẫn được giữ trong bảng)")
        return 0
    print(f"#{args.id}: không discard được (không tồn tại hoặc không còn 'open')")
    return 1


def cmd_rediagnose(args) -> int:
    changes = store.rediagnose_open()
    if not changes:
        print("Không có dòng 'open' nào đổi chẩn đoán.")
        return 0
    for dl_id, old, new in changes:
        print(f"#{dl_id}: {old or '-'}  ->  {new or '-'}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Quản lý dead letter")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("list")
    p.add_argument("--status", choices=[store.OPEN, store.REPLAYED, store.DISCARDED])
    p.set_defaults(fn=cmd_list)

    p = sub.add_parser("show")
    p.add_argument("id", type=int)
    p.set_defaults(fn=cmd_show)

    p = sub.add_parser("replay")
    p.add_argument("id", type=int, nargs="?")
    p.add_argument("--all-open", action="store_true")
    p.add_argument("--force", action="store_true", help="replay cả message có chẩn đoán dữ liệu hỏng")
    p.set_defaults(fn=cmd_replay)

    p = sub.add_parser("discard")
    p.add_argument("id", type=int)
    p.add_argument("--reason", required=True)
    p.set_defaults(fn=cmd_discard)

    p = sub.add_parser("rediagnose")
    p.set_defaults(fn=cmd_rediagnose)

    args = ap.parse_args(argv)
    store.init_schema()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())