"""Ledger chống xử lý trùng: khóa (consumer, event_id).

Vì sao không còn là (order_id, event):
  * (order_id, event) coi hai sự kiện KHÁC NHAU cùng loại trên cùng một đơn là trùng
    (vd. hai lần 'item_added', hai lần 'payment_captured') -> bị bỏ qua âm thầm, mất dữ liệu.
  * Sự kiện không gắn order_id (shipment, customer...) không có khóa.
  * Mỗi consumer có ledger riêng (cột consumer), nếu không consumer này "xí chỗ" thay consumer kia.
  * event_id do producer sinh một lần cho một sự kiện logic, nên giao lại / replay DMQ có CÙNG
    event_id -> bị chặn đúng; còn hai sự kiện khác nhau có event_id khác nhau -> không bị chặn nhầm.

Gọi claim() trong CÙNG transaction với việc ghi nghiệp vụ (như db.claim_event trước đây):
rollback thì claim cũng mất, lần giao lại sẽ xử lý lại.

Backfill từ bảng cũ (chạy một lần, kiểm tra tên cột trong db.py trước), để bản giao lại của payload
phẳng cũ vẫn bị chặn:
    INSERT INTO event_ledger (consumer, event_id, event_type, order_id, schema_version, worker)
    SELECT 'order-processor', 'legacy:' || order_id::text || ':' || event, event, order_id::text, 1, 'backfill'
    FROM processed_events
    ON CONFLICT DO NOTHING;
"""
import db

DDL = """
CREATE TABLE IF NOT EXISTS event_ledger (
    consumer        TEXT NOT NULL,
    event_id        TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    order_id        TEXT,
    schema_version  INTEGER NOT NULL,
    worker          TEXT,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS event_ledger_order_idx ON event_ledger (order_id, event_type);
"""


def init_schema() -> None:
    with db.transaction() as cur:
        cur.execute(DDL)


def claim(cur, consumer: str, ev, worker: str) -> bool:
    """True nếu đây là lần đầu consumer này thấy event_id; False nếu là bản trùng."""
    cur.execute(
        "INSERT INTO event_ledger (consumer, event_id, event_type, order_id, schema_version, worker) "
        "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (consumer, event_id) DO NOTHING "
        "RETURNING event_id",
        (consumer, ev.event_id, ev.event_type, getattr(ev.data, "order_id", None),
         ev.schema_version, worker))
    return cur.fetchone() is not None