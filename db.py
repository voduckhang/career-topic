"""Tầng PostgreSQL cho idempotency.

Ý tưởng cốt lõi: bảng event_ledger có khóa chính (consumer, event_id). event_id do producer cấp
(xem contracts.py), mỗi consumer có ledger riêng. Worker "xí chỗ" (claim)
sự kiện bằng INSERT ... ON CONFLICT DO NOTHING TRONG CÙNG TRANSACTION với nghiệp vụ:
  - claim thành công (rowcount = 1) -> làm nghiệp vụ -> COMMIT: cả hai cùng có hiệu lực
  - claim thất bại (rowcount = 0)   -> sự kiện đã xử lý rồi -> bỏ qua, vẫn ACCEPTED
  - lỗi giữa chừng                  -> ROLLBACK: claim biến mất, lần giao lại sẽ làm lại từ đầu

Biến môi trường: DATABASE_URL (mặc định khớp lệnh docker run trong hướng dẫn).
"""
import os
from contextlib import contextmanager

import psycopg
from psycopg import errors as pgerr

from errors import PermanentError, TransientError

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://solace:solace@localhost:5432/solace_demo")

PRODUCTS = ["Áo thun", "Giày thể thao", "Balo", "Tai nghe"]  # khớp PRODUCTS của publisher
INITIAL_STOCK = 10_000

SCHEMA = """
CREATE TABLE IF NOT EXISTS inventory (
    product       text PRIMARY KEY,
    initial_stock int  NOT NULL,
    stock         int  NOT NULL CHECK (stock >= 0)   -- bất biến: không bao giờ âm
);
CREATE TABLE IF NOT EXISTS orders (
    order_id   text PRIMARY KEY,
    customer   text,
    product    text NOT NULL REFERENCES inventory(product),
    quantity   int  NOT NULL CHECK (quantity > 0),
    total      bigint,
    status     text NOT NULL,                        -- 'created'|'paid'|'shipped'|'refunded'|'cancelled'
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS event_ledger (
    consumer       text NOT NULL,                    -- tên logic của consumer (KHÔNG phải pid)
    event_id       text NOT NULL,                    -- định danh sự kiện logic do producer cấp
    event_type     text NOT NULL,
    order_id       text,
    schema_version int  NOT NULL,
    worker         text,
    processed_at   timestamptz NOT NULL DEFAULT now(),
    dup_count      int  NOT NULL DEFAULT 0,          -- số lần bản trùng bị chặn
    PRIMARY KEY (consumer, event_id)                 -- "chìa khóa" idempotency
);
CREATE INDEX IF NOT EXISTS event_ledger_order_idx ON event_ledger (order_id, event_type);

-- Vòng đời đơn hàng. CREATE TABLE IF NOT EXISTS không sửa bảng cũ, nên cột/ràng buộc mới được thêm
-- tại đây; chỉ ALTER khi còn thiếu để mỗi lần khởi động worker không phải xin khóa bảng vô ích.
-- shipped_at còn dùng để phân biệt đơn 'refunded' từ 'paid' (chưa giao) với từ 'shipped'.
DO $$
DECLARE c text;
BEGIN
    FOREACH c IN ARRAY ARRAY['paid_at', 'shipped_at', 'refunded_at'] LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema = current_schema()
                         AND table_name = 'orders' AND column_name = c) THEN
            EXECUTE 'ALTER TABLE orders ADD COLUMN ' || quote_ident(c) || ' timestamptz';
        END IF;
    END LOOP;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'orders_status_check') THEN
        ALTER TABLE orders ADD CONSTRAINT orders_status_check
            CHECK (status IN ('created', 'paid', 'shipped', 'refunded', 'cancelled'));
    END IF;
EXCEPTION WHEN duplicate_object THEN NULL;  -- hai worker khởi động cùng lúc
END $$;
"""

ORDER_CONSUMER = "order-processor"  # tên consumer của order_processor trong event_ledger

# Bảng cũ processed_events (khóa (order_id, event)) đã bị thay bằng event_ledger. Nếu còn, nạp lại sang
# ledger với event_id "legacy:<order_id>:<event>" (đúng id mà contracts.py gán cho payload phẳng cũ) để bản
# giao lại của sự kiện cũ vẫn bị chặn. Sau khi chuyển xong có thể DROP TABLE processed_events.
_LEGACY_EXISTS = "SELECT to_regclass('processed_events') IS NOT NULL"
_LEGACY_BACKFILL = """
INSERT INTO event_ledger (consumer, event_id, event_type, order_id, schema_version,
                          worker, processed_at, dup_count)
SELECT %s, 'legacy:' || order_id || ':' || event, event, order_id, 1, worker, processed_at, dup_count
FROM processed_events
ON CONFLICT DO NOTHING
"""

_conn = None


def connect() -> psycopg.Connection:
    # autocommit=True: ta tự mở transaction rõ ràng bằng conn.transaction()
    # statement_timeout / lock_timeout: không để câu lệnh treo vô hạn khi DB nghẽn hoặc khóa chéo
    return psycopg.connect(
        DATABASE_URL, autocommit=True, connect_timeout=5,
        options="-c statement_timeout=5000 -c lock_timeout=3000",
    )


def get_conn() -> psycopg.Connection:
    global _conn
    if _conn is None or _conn.closed:
        _conn = connect()
    return _conn


def reset_conn() -> None:
    global _conn
    try:
        if _conn is not None:
            _conn.close()
    except Exception:
        pass
    _conn = None


def _has_legacy_table(conn) -> bool:
    return conn.execute(_LEGACY_EXISTS).fetchone()[0]


def init_schema() -> None:
    """Tạo bảng (nếu chưa có), nạp tồn kho ban đầu và nạp lại dấu xử lý từ bảng cũ (nếu còn).
    Chạy lại nhiều lần vẫn an toàn."""
    with connect() as conn:
        conn.execute(SCHEMA)
        for p in PRODUCTS:
            conn.execute(
                "INSERT INTO inventory (product, initial_stock, stock) VALUES (%s, %s, %s) "
                "ON CONFLICT (product) DO NOTHING", (p, INITIAL_STOCK, INITIAL_STOCK))
        if _has_legacy_table(conn):
            conn.execute(_LEGACY_BACKFILL, (ORDER_CONSUMER,))


def reset_data() -> None:
    """Xóa sạch dữ liệu demo và nạp lại tồn kho ban đầu."""
    init_schema()
    with connect() as conn:
        conn.execute("TRUNCATE event_ledger, orders")
        if _has_legacy_table(conn):  # xóa luôn, kẻo lần init_schema sau nạp lại dấu cũ và chặn nhầm đơn mới
            conn.execute("TRUNCATE processed_events")
        conn.execute("UPDATE inventory SET stock = initial_stock")


@contextmanager
def transaction():
    """BEGIN ... COMMIT (hoặc ROLLBACK nếu có lỗi), kèm dịch lỗi Postgres sang quy ước của ta:
        deadlock / lock timeout / statement timeout / mất kết nối -> TransientError (retry được)
        dữ liệu vi phạm ràng buộc (CHECK, FK, kiểu dữ liệu)       -> PermanentError (retry vô ích)
    """
    try:
        conn = get_conn()
        with conn.transaction():
            with conn.cursor() as cur:
                yield cur
    except (pgerr.DeadlockDetected, pgerr.SerializationFailure,
            pgerr.LockNotAvailable, pgerr.QueryCanceled) as e:
        raise TransientError(f"DB tạm thời không xử lý được ({type(e).__name__})") from e
    except (psycopg.OperationalError, psycopg.InterfaceError) as e:
        reset_conn()  # kết nối có thể đã hỏng; lần giao lại sẽ mở kết nối mới
        raise TransientError(f"Mất kết nối DB ({type(e).__name__}: {e})") from e
    except (pgerr.IntegrityError, pgerr.DataError) as e:
        raise PermanentError(f"DB từ chối dữ liệu ({type(e).__name__}: {e})") from e


def claim_event(cur, consumer: str, ev, worker: str) -> bool:
    """Xí chỗ sự kiện. True = lần đầu (cứ làm nghiệp vụ), False = bản trùng (bỏ qua).
    `ev` là contracts.ParsedEvent (cần event_id, event_type, schema_version, data).

    ON CONFLICT DO NOTHING là một thao tác nguyên tử: nếu hai worker claim cùng lúc, worker
    thứ hai CHỜ transaction của worker thứ nhất kết thúc. Thứ nhất COMMIT -> thứ hai nhận
    rowcount 0 (trùng). Thứ nhất ROLLBACK -> thứ hai claim được và làm thay.
    """
    cur.execute(
        "INSERT INTO event_ledger (consumer, event_id, event_type, order_id, schema_version, worker) "
        "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (consumer, event_id) DO NOTHING",
        (consumer, ev.event_id, ev.event_type, getattr(ev.data, "order_id", None),
         ev.schema_version, worker))
    if cur.rowcount == 1:
        return True
    cur.execute("UPDATE event_ledger SET dup_count = dup_count + 1 "
                "WHERE consumer = %s AND event_id = %s", (consumer, ev.event_id))
    return False


# ---------- Các hàm chỉ ĐỌC, dùng cho db_report.py và reconcile.py ----------

def processed_events(conn) -> dict[str, int]:
    """{ khóa đối chiếu: dup_count } cho mọi sự kiện order_processor đã xử lý.
    Khóa đối chiếu chính là application_message_id mà publisher gắn vào message (xem reconcile.py):
      - sự kiện có envelope: event_id
      - sự kiện phẳng cũ   : "order_id:event" (bỏ tiền tố "legacy:" của event_id), như trước đây."""
    rows = conn.execute("SELECT event_id, dup_count FROM event_ledger WHERE consumer = %s",
                        (ORDER_CONSUMER,)).fetchall()
    return {eid.removeprefix("legacy:"): dup for eid, dup in rows}


def inventory_rows(conn) -> list[tuple]:
    """(product, tồn ban đầu, tồn hiện tại, tổng số lượng các đơn đang GIỮ hàng).
    Đơn giữ hàng: created/paid/shipped, và refunded TỪ shipped (hàng đã đi, kho không tự hoàn).
    Đơn refunded từ paid (chưa có shipped_at) và đơn cancelled đã hoàn kho nên không tính."""
    rows = conn.execute("""
        SELECT i.product, i.initial_stock, i.stock,
               coalesce(sum(o.quantity) FILTER (
                   WHERE o.status IN ('created', 'paid', 'shipped')
                      OR (o.status = 'refunded' AND o.shipped_at IS NOT NULL)), 0)
        FROM inventory i LEFT JOIN orders o ON o.product = i.product
        GROUP BY i.product, i.initial_stock, i.stock ORDER BY i.product""").fetchall()
    return [(p, initial, actual, int(active)) for p, initial, actual, active in rows]


def inventory_mismatches(rows: list[tuple]) -> list[tuple]:
    """Bất biến: tồn hiện tại = tồn ban đầu - tổng số lượng đơn đang giữ hàng.
    Trả về [(product, kỳ vọng, thực tế)] cho các sản phẩm bị lệch."""
    return [(p, initial - active, actual) for p, initial, actual, active in rows
            if actual != initial - active]


def orphan_orders(conn) -> list[str]:
    """Đơn có trong bảng orders nhưng thiếu dấu xử lý tương ứng: dấu hiệu ghi dữ liệu
    lách qua cơ chế claim (hoặc transaction bị cắt nửa chừng). Mỗi bước vòng đời đã đi qua
    (paid_at / shipped_at / refunded / cancelled) phải có sự kiện tương ứng trong ledger."""
    def missing(event_type: str) -> str:  # event_type là hằng số nội bộ, không nhận từ đầu vào
        return (f"NOT EXISTS (SELECT 1 FROM event_ledger p WHERE p.consumer = %(c)s "
                f"AND p.order_id = o.order_id AND p.event_type = '{event_type}')")

    rows = conn.execute(f"""
        SELECT o.order_id FROM orders o
        WHERE {missing('created')}
           OR (o.status = 'cancelled'       AND {missing('cancelled')})
           OR (o.paid_at     IS NOT NULL    AND {missing('paid')})
           OR (o.shipped_at  IS NOT NULL    AND {missing('shipped')})
           OR (o.status = 'refunded'        AND {missing('refunded')})
        ORDER BY o.order_id""", {"c": ORDER_CONSUMER}).fetchall()
    return [r[0] for r in rows]