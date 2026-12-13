"""Sửa MỘT LẦN các dòng dead_letters do bản dlq_worker cũ lưu (payload còn lớp bọc của broker).

Bóc lớp bọc rồi tính lại diagnosis. Không mất dữ liệu: lớp bọc là phần header/NUL cố định,
nội dung gốc nằm nguyên bên trong. Chạy lại nhiều lần vẫn an toàn (dòng đã sạch thì bỏ qua).

    python dlq_repair.py
"""
import db
import dlq_store as store


def main() -> None:
    store.init_schema()
    fixed = 0
    with db.transaction() as cur:
        cur.execute("SELECT id, topic, payload FROM dead_letters ORDER BY id FOR UPDATE")
        for dl_id, topic, payload in cur.fetchall():
            raw = bytes(payload)
            clean = store.unwrap_sdt_text(raw)
            if clean == raw:
                continue
            diagnosis = store.diagnose(topic, clean)
            cur.execute("UPDATE dead_letters SET payload = %s, diagnosis = %s WHERE id = %s",
                        (clean, diagnosis, dl_id))
            print(f"#{dl_id}: đã bóc lớp bọc, chẩn đoán mới: {diagnosis or '-'}")
            fixed += 1
    print(f"Xong: sửa {fixed} dòng.")


if __name__ == "__main__":
    main()