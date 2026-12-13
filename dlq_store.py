"""Kho dead letter trong PostgreSQL: bảng dead_letters và các thao tác cho worker, CLI, reconcile.

Vòng đời một dòng:   open --replay--> replayed
                     open --discard-> discarded
Chỉ chuyển trạng thái từ 'open'. Message đã replay mà chết lần nữa sẽ tạo dòng MỚI (broker_message_id
khác), có properties["x-replay-of"] trỏ về dòng cũ để truy vết.

payload lưu NGUYÊN BYTE (BYTEA), không parse: message hỏng chính là thứ DMQ chứa.
"""
from __future__ import annotations

import hashlib

import db

OPEN, REPLAYED, DISCARDED = "open", "replayed", "discarded"

DDL = """
CREATE TABLE IF NOT EXISTS dead_letters (
    id                      BIGSERIAL PRIMARY KEY,
    broker_message_id       TEXT NOT NULL UNIQUE,   -- khóa chống ghi trùng khi broker giao lại
    application_message_id  TEXT,                   -- khóa mà ledger/reconcile dùng
    topic                   TEXT NOT NULL,          -- topic gốc (shop/orders/created ...)
    payload                 BYTEA NOT NULL,
    properties              JSONB NOT NULL DEFAULT '{}'::jsonb,
    diagnosis               TEXT,                   -- NULL = payload hợp lệ theo parse_order
    redelivered             BOOLEAN NOT NULL DEFAULT FALSE,
    received_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    status                  TEXT NOT NULL DEFAULT 'open'
                            CHECK (status IN ('open', 'replayed', 'discarded')),
    status_changed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    note                    TEXT
);
CREATE INDEX IF NOT EXISTS dead_letters_status_idx ON dead_letters (status, id);
CREATE INDEX IF NOT EXISTS dead_letters_app_id_idx ON dead_letters (application_message_id);
"""

COLS = ("id", "broker_message_id", "application_message_id", "topic", "payload", "properties",
        "diagnosis", "redelivered", "received_at", "status", "status_changed_at", "note")
_SELECT = f"SELECT {', '.join(COLS)} FROM dead_letters"


def init_schema() -> None:
    with db.transaction() as cur:
        cur.execute(DDL)


def _row(r) -> dict:
    d = dict(zip(COLS, r))
    d["payload"] = bytes(d["payload"])  # psycopg2 trả memoryview
    return d


def dedupe_key(broker_id: str | None, app_id: str | None, topic: str, payload: bytes,
               replay_of: str | None) -> str:
    """Khóa nhận diện MỘT message vật lý trong DMQ.
    Ưu tiên message id do broker cấp. Nếu API không trả về thì băm nội dung + x-replay-of
    (x-replay-of khác nhau giữa các lần replay nên lần chết thứ hai không bị coi là trùng)."""
    if broker_id:
        return f"mid:{broker_id}"
    h = hashlib.sha256()
    for part in (app_id or "", topic, replay_of or ""):
        h.update(part.encode("utf-8"))
        h.update(b"\0")
    h.update(payload)
    return f"sha:{h.hexdigest()}"


def unwrap_sdt_text(raw: bytes) -> bytes:
    """Bóc lớp bọc của broker quanh message dạng text.

    get_payload_as_bytes() của message text trả về: 1 byte kiểu (0x1F) + 4 byte độ dài big-endian
    (TỔNG độ dài gồm cả header) + nội dung + 1 byte NUL. Chỉ bóc khi cả ba dấu hiệu khớp,
    nên payload nhị phân thật gần như không bị nhận nhầm."""
    if (len(raw) >= 6 and raw[0] == 0x1F and raw[-1] == 0
            and int.from_bytes(raw[1:5], "big") == len(raw)):
        return raw[5:-1]
    return raw


def diagnose(topic: str, payload: bytes) -> str | None:
    """Chạy lại phần kiểm tra hợp đồng của order_processor (envelope + schema theo schema_version).
    Trả về lý do nếu dữ liệu hỏng, None nếu hợp lệ (khi đó nhiều khả năng là hết lượt giao lại do lỗi tạm thời).
    Lưu ý: diagnosis được ghi lúc nhận; dòng bị chặn vì 'schema_version chưa hỗ trợ' sẽ không tự
    đổi sau khi deploy consumer mới -> chạy `dlq_tool.py rediagnose` (hoặc dùng --force) trước khi replay."""
    from errors import PermanentError
    from order_processor import CONTRACT

    event = topic.split("/")[-1]
    if event not in CONTRACT.event_types:
        return f"Sự kiện chưa hỗ trợ: {topic}"
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as e:
        return f"Payload không phải UTF-8: {e}"
    try:
        CONTRACT.parse(topic, text)
    except PermanentError as e:
        return str(e)
    return None


# ---------- Worker ----------

def save(cur, rec: dict) -> bool:
    """Ghi một dead letter. True nếu là dòng mới, False nếu đã có (broker giao lại)."""
    import json
    cur.execute(
        "INSERT INTO dead_letters (broker_message_id, application_message_id, topic, payload, "
        "properties, diagnosis, redelivered) VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s) "
        "ON CONFLICT (broker_message_id) DO NOTHING RETURNING id",
        (rec["broker_message_id"], rec["application_message_id"], rec["topic"], rec["payload"],
         json.dumps(rec["properties"], default=str), rec["diagnosis"], rec["redelivered"]))
    return cur.fetchone() is not None


# ---------- CLI ----------

def list_rows(status: str | None = None) -> list[dict]:
    with db.transaction() as cur:
        if status:
            cur.execute(_SELECT + " WHERE status = %s ORDER BY id", (status,))
        else:
            cur.execute(_SELECT + " ORDER BY id")
        return [_row(r) for r in cur.fetchall()]


def get_row(dl_id: int) -> dict | None:
    with db.transaction() as cur:
        cur.execute(_SELECT + " WHERE id = %s", (dl_id,))
        r = cur.fetchone()
        return _row(r) if r else None


def replay_one(dl_id: int, publish, force: bool = False) -> str:
    """Trả về 'replayed' | 'blocked' | 'skipped'.

    Khóa dòng (FOR UPDATE SKIP LOCKED), publish và CHỜ broker xác nhận, rồi mới đổi sang 'replayed'
    trong cùng transaction. publish lỗi -> rollback, dòng vẫn 'open'.
    Nếu process chết giữa 'đã publish' và 'đã commit' thì lần replay sau gửi trùng; order_processor
    chặn bằng processed_events.
    """
    with db.transaction() as cur:
        cur.execute(_SELECT + " WHERE id = %s AND status = 'open' FOR UPDATE SKIP LOCKED", (dl_id,))
        r = cur.fetchone()
        if r is None:
            return "skipped"  # không tồn tại, không còn 'open', hoặc người khác đang xử lý
        row = _row(r)
        if row["diagnosis"] and not force:
            return "blocked"
        publish(row)
        cur.execute("UPDATE dead_letters SET status = 'replayed', status_changed_at = now() "
                    "WHERE id = %s", (dl_id,))
    return "replayed"


def discard_one(dl_id: int, reason: str) -> bool:
    with db.transaction() as cur:
        cur.execute("UPDATE dead_letters SET status = 'discarded', status_changed_at = now(), "
                    "note = %s WHERE id = %s AND status = 'open'", (reason, dl_id))
        return cur.rowcount == 1


def rediagnose_open() -> list[tuple[int, str | None, str | None]]:
    """Chẩn đoán lại mọi dòng 'open' bằng hợp đồng HIỆN TẠI của order_processor (diagnosis được ghi lúc
    nhận nên cũ đi sau khi deploy schema mới). Trả về [(id, diagnosis cũ, diagnosis mới)] cho dòng đổi."""
    changes = [(r["id"], r["diagnosis"], diagnose(r["topic"], r["payload"]))
               for r in list_rows(OPEN)]
    changes = [c for c in changes if c[1] != c[2]]
    if changes:
        with db.transaction() as cur:
            for dl_id, _, new in changes:
                cur.execute("UPDATE dead_letters SET diagnosis = %s WHERE id = %s AND status = 'open'",
                            (new, dl_id))
    return changes


# ---------- reconcile ----------

def latest_status_by_app_id() -> dict[str, str]:
    """Trạng thái của dòng MỚI NHẤT theo application_message_id."""
    with db.transaction() as cur:
        cur.execute(
            "SELECT DISTINCT ON (application_message_id) application_message_id, status "
            "FROM dead_letters WHERE application_message_id IS NOT NULL "
            "ORDER BY application_message_id, id DESC")
        return {k: v for k, v in cur.fetchall()}