"""Hợp đồng sự kiện dùng chung: ENVELOPE + registry schema theo (event_type, schema_version).

Envelope (JSON trên đường truyền):
    {
      "event_id":       "uuid",             # định danh MỘT sự kiện logic; producer sinh MỘT lần và giữ nguyên khi retry
      "event_type":     "created",          # phải khớp phần cuối của topic (shop/orders/created)
      "schema_version": 1,                  # phiên bản schema của "data"
      "occurred_at":    "2026-12-13T10:00:00+07:00",
      "data":           { ...nghiệp vụ... },
      "meta":           { ...tùy chọn, không thuộc nghiệp vụ (vd "_simulate")... }
    }

Nguyên tắc:
  * Envelope là của CHUNG; schema của "data" do TỪNG consumer tự khai báo (consumer-driven contract).
    Mỗi service chỉ khai báo trường nó dùng và bỏ qua trường thừa (tolerant reader), nên producer
    thêm trường mới không làm gãy consumer cũ. Đổi phá vỡ (xóa/đổi nghĩa trường) -> tăng schema_version.
  * Mọi lỗi hợp đồng đều là PermanentError (retry vô ích -> vào DMQ, replay được sau khi sửa/deploy).
  * Tương thích ngược: payload phẳng kiểu cũ (không có event_id/schema_version) được bọc tự động,
    event_id = "legacy:<order_id>:<event>" => hành vi chống trùng y hệt khóa (order_id, event) trước đây.
    Tắt hẳn bằng biến môi trường ALLOW_LEGACY_PAYLOAD=0 khi mọi producer đã chuyển xong.
"""
from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Annotated, Any, Mapping

from pydantic import (AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, StrictInt,
                      ValidationError)

from errors import PermanentError

ALLOW_LEGACY = os.getenv("ALLOW_LEGACY_PAYLOAD", "1") == "1"
LEGACY_VERSION = 1  # payload phẳng cũ có cùng hình dạng với data của v1


# ---------- kiểu dùng chung cho các schema "data" ----------

def _order_id(v):
    # producer cũ có thể gửi số; chuẩn hóa về chuỗi để khóa ổn định
    if isinstance(v, int) and not isinstance(v, bool):
        return str(v)
    return v


OrderId = Annotated[str, BeforeValidator(_order_id), Field(min_length=1, max_length=128)]
# Tiền: SỐ NGUYÊN theo đơn vị nhỏ nhất (đồng), khớp cột orders.total (bigint). Số thực (kể cả 100.0)
# bị từ chối ngay ở hợp đồng thay vì để Postgres làm tròn âm thầm; bool cũng bị từ chối (StrictInt).
Money = StrictInt


class EventData(BaseModel):
    """Lớp cơ sở cho schema 'data' của từng consumer: bỏ qua trường thừa, bất biến."""
    model_config = ConfigDict(extra="ignore", frozen=True)


# ---------- envelope ----------

class Envelope(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)
    event_id: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1)
    schema_version: StrictInt = Field(ge=1)
    occurred_at: AwareDatetime
    data: dict[str, Any]
    meta: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True)
class ParsedEvent:
    event_id: str
    event_type: str
    schema_version: int
    occurred_at: datetime
    data: EventData          # đã validate theo schema của consumer
    meta: dict
    legacy: bool = False


def _fmt(e: ValidationError) -> str:
    # include_input=False: không đưa giá trị (có thể là PII như tên khách) vào log/DMQ diagnosis
    return "; ".join(
        f"{'.'.join(map(str, x['loc'])) or '<root>'}: {x['msg']}"
        for x in e.errors(include_url=False, include_input=False))


def _legacy_envelope(event: str, raw: dict) -> Envelope:
    order_id = raw.get("order_id")
    if order_id in (None, ""):
        raise PermanentError(f"Thiếu trường ['order_id'] cho sự kiện '{event}'")
    return Envelope(
        event_id=f"legacy:{order_id}:{event}",
        event_type=event,
        schema_version=LEGACY_VERSION,
        occurred_at=datetime.now(timezone.utc),  # không biết thời điểm thật
        data={k: v for k, v in raw.items() if not k.startswith("_")},
        meta={k: v for k, v in raw.items() if k.startswith("_")},
    )


class EventContract:
    """Registry của MỘT consumer: {(event_type, schema_version): lớp pydantic}."""

    def __init__(self, name: str, schemas: Mapping[tuple[str, int], type[EventData]]):
        self.name = name
        self._schemas = dict(schemas)
        self.event_types = frozenset(e for e, _ in self._schemas)

    def versions(self, event: str) -> list[int]:
        return sorted(v for e, v in self._schemas if e == event)

    def parse(self, topic: str, payload: str) -> ParsedEvent:
        event = topic.split("/")[-1]
        if event not in self.event_types:
            raise PermanentError(f"Sự kiện chưa hỗ trợ: {topic}")

        try:
            raw = json.loads(payload)
        except json.JSONDecodeError as e:
            raise PermanentError(f"JSON không hợp lệ: {e}") from e
        if not isinstance(raw, dict):
            raise PermanentError("Payload phải là một JSON object")

        legacy = "event_id" not in raw and "schema_version" not in raw
        if legacy:
            if not ALLOW_LEGACY:
                raise PermanentError("Payload thiếu envelope (event_id, schema_version)")
            env = _legacy_envelope(event, raw)
        else:
            try:
                env = Envelope.model_validate(raw)
            except ValidationError as e:
                raise PermanentError(f"Envelope không hợp lệ: {_fmt(e)}") from e
            if env.event_type != event:
                raise PermanentError(
                    f"event_type '{env.event_type}' không khớp topic '{topic}'")

        model = self._schemas.get((event, env.schema_version))
        if model is None:
            raise PermanentError(
                f"schema_version {env.schema_version} chưa hỗ trợ cho '{event}' "
                f"(hỗ trợ: {self.versions(event)})")
        try:
            data = model.model_validate(env.data)
        except ValidationError as e:
            raise PermanentError(
                f"Dữ liệu '{event}' v{env.schema_version} không hợp lệ: {_fmt(e)}") from e

        return ParsedEvent(env.event_id, event, env.schema_version, env.occurred_at,
                           data, env.meta, legacy)

    def json_schemas(self) -> dict[str, dict]:
        """JSON Schema của từng (event, version) để chia sẻ cho producer / đưa vào tài liệu."""
        return {f"{e}.v{v}": m.model_json_schema() for (e, v), m in sorted(self._schemas.items())}


# ---------- phía producer ----------

def build_envelope(event_type: str, data: dict, *, event_id: str | None = None,
                   schema_version: int = 1, occurred_at: datetime | None = None,
                   meta: dict | None = None) -> str:
    """Dựng payload chuẩn. Muốn retry publish an toàn: sinh event_id MỘT lần (lưu cùng nghiệp vụ,
    lý tưởng là outbox) rồi truyền lại ở mọi lần thử, đừng để mỗi lần gọi sinh uuid mới."""
    return json.dumps({
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": schema_version,
        "occurred_at": (occurred_at or datetime.now(timezone.utc)).isoformat(),
        "data": data,
        "meta": meta or {},
    }, ensure_ascii=False, default=str)