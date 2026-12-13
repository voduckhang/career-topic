"""Test các hàm thuần của DLQ và phần reconcile mới. Không cần Postgres hay broker:  pytest test_dlq.py"""
from collections import Counter
from types import SimpleNamespace

import dlq_store
import reconcile

OK_PAYLOAD = b'{"order_id": "o1", "product": "p", "quantity": 1, "total": 10}'


def entry():
    return SimpleNamespace(attempts=1, acked=1, nacked=0, unconfirmed=0, dmq_eligible=True, ttl_ms=None)


def classify(dead, dmq=None, queue=None, processed=None):
    snap = reconcile.BrokerSnapshot(dmq=dmq, queue=queue)
    return reconcile.classify({"k": entry()}, processed or {}, snap, dead)


# ---- diagnose ----
def test_diagnose_valid_payload_has_no_diagnosis():
    assert dlq_store.diagnose("shop/orders/created", OK_PAYLOAD) is None


def test_diagnose_bad_json():
    assert "JSON" in dlq_store.diagnose("shop/orders/created", b"{oops")


def test_diagnose_missing_fields():
    assert "Thiếu" in dlq_store.diagnose("shop/orders/created", b'{"order_id": "o1"}')


def test_diagnose_unknown_event():
    assert "chưa hỗ trợ" in dlq_store.diagnose("shop/orders/shipped", OK_PAYLOAD)


def test_diagnose_non_utf8():
    assert "UTF-8" in dlq_store.diagnose("shop/orders/created", b"\xff\xfe")


# ---- dedupe_key ----
def test_dedupe_prefers_broker_id():
    assert dlq_store.dedupe_key("123", "a", "t", b"x", None) == "mid:123"


def test_dedupe_fallback_is_stable_and_separates_replays():
    a = dlq_store.dedupe_key(None, "a", "t", b"x", None)
    assert a == dlq_store.dedupe_key(None, "a", "t", b"x", None)       # cùng message nhận lại
    assert a != dlq_store.dedupe_key(None, "a", "t", b"x", "7")        # lần chết sau khi replay


# ---- reconcile với dead_letters ----
def test_open_dead_letter_is_in_dmq_even_without_broker():
    assert classify({"k": "open"}).status["k"] == reconcile.IN_DMQ


def test_discarded_is_reported_as_discarded():
    assert classify({"k": "discarded"}, Counter(), Counter()).status["k"] == reconcile.DISCARDED


def test_replayed_but_nowhere_is_missing():
    assert classify({"k": "replayed"}, Counter(), Counter()).status["k"] == reconcile.MISSING


def test_replayed_and_back_in_queue_is_in_queue():
    assert classify({"k": "replayed"}, Counter(), Counter({"k": 1})).status["k"] == reconcile.IN_QUEUE


def test_processed_wins_over_open_dead_letter():
    assert classify({"k": "open"}, processed={"k": 1}).status["k"] == reconcile.PROCESSED


# ---- unwrap_sdt_text ----
def _wrap(body: bytes) -> bytes:
    return b"\x1f" + (len(body) + 6).to_bytes(4, "big") + body + b"\x00"


def test_unwrap_removes_broker_wrapper():
    body = b'{"order_id": "e2fe5425", "customer": "An", "quantity": 3, "total": 1200000}'
    wrapped = _wrap(body)
    assert wrapped[:5] == b"\x1f\x00\x00\x00Q"          # đúng như dữ liệu thật của dòng #2
    assert dlq_store.unwrap_sdt_text(wrapped) == body


def test_unwrap_leaves_plain_and_inconsistent_payloads_alone():
    assert dlq_store.unwrap_sdt_text(OK_PAYLOAD) == OK_PAYLOAD
    bad_len = b"\x1f" + (99).to_bytes(4, "big") + b"abc\x00"
    assert dlq_store.unwrap_sdt_text(bad_len) == bad_len
    assert dlq_store.unwrap_sdt_text(b"") == b""


def test_wrapped_order_missing_product_is_diagnosed_after_unwrap():
    body = b'{"order_id": "e2fe5425", "customer": "An", "quantity": 3, "total": 1200000}'
    assert "product" in dlq_store.diagnose("shop/orders/created", dlq_store.unwrap_sdt_text(_wrap(body)))