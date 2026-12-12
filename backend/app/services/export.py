"""导出与签收：共享的记录读取边界、流式 CSV 编码、批次回执与审计核验。

下载入口和审计复核都经由 `resolve_scope` / `open_scope` 读取同一份范围快照：
范围在读取开始时按记录版本确定，之后台账变动不会改变本次下载的成员。
"""

from __future__ import annotations

import csv
import io
import json
import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterator
from uuid import uuid4

from app.store import ReadLease, store

CSV_CHUNK_RECORDS = 20
HEADER_PREFIX = ("id",)
_LAST_COLUMN = "status"


def encode_field(value: Any) -> Any:
    """保持既有转义：公式注入前缀加单引号，其余内容原样输出。"""
    text = str(value or "")
    return "'" + text if text.startswith(("=", "+", "-", "@")) else value


def csv_header(list_fields: list[str]) -> str:
    output = io.StringIO()
    output.write("﻿")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow([*HEADER_PREFIX, *list_fields, _LAST_COLUMN])
    return output.getvalue()


def csv_line(record: dict[str, Any], list_fields: list[str]) -> str:
    output = io.StringIO()
    csv.writer(output, lineterminator="\n").writerow(
        [
            encode_field(value)
            for value in [
                record.get("id"),
                *(record.get(name, "") for name in list_fields),
                record.get(_LAST_COLUMN, ""),
            ]
        ]
    )
    return output.getvalue()


def _iter_records(text: str) -> Iterator[dict[str, Any]]:
    """逐条解码存储中的 JSON 数组，避免一次性展开整份台账。"""
    decoder = json.JSONDecoder()
    index = text.find("[")
    if index < 0:
        return
    index += 1
    length = len(text)
    while index < length:
        while index < length and text[index] in " \t\r\n,":
            index += 1
        if index >= length or text[index] == "]":
            return
        record, index = decoder.raw_decode(text, index)
        yield record


@dataclass(frozen=True)
class ScopeDefinition:
    """一次导出的记录范围：模块、过滤条件与确定范围时的记录版本。"""

    module: str
    filters: dict[str, str] = field(default_factory=dict)
    keyword: str | None = None
    status: str | None = None
    version: str = ""

    @property
    def canonical(self) -> dict[str, Any]:
        return {
            "module": self.module,
            "filters": dict(sorted(self.filters.items())),
            "keyword": self.keyword,
            "status": self.status,
            "version": str(self.version),
        }

    def matches(self, record: dict[str, Any], list_fields: list[str]) -> bool:
        for name, expected in self.filters.items():
            if name in list_fields and expected.casefold() not in str(
                record.get(name, "")
            ).casefold():
                return False
        if self.keyword and list_fields:
            first = list_fields[0]
            if self.keyword.casefold() not in str(record.get(first, "")).casefold():
                return False
        if self.status and record.get(_LAST_COLUMN) != self.status:
            return False
        return True


class ScopeStream:
    """共享读取边界。

    版本校验在读取开始时完成；记录在送出过程中按需解码，不预先生成整份报告。
    首批内容送出后即释放读取占用，后续中断不再长占台账。
    """

    def __init__(self, definition: ScopeDefinition, list_fields: list[str], lease: ReadLease):
        self.definition = definition
        self.list_fields = list_fields
        self._lease = lease
        self._records: Iterator[dict[str, Any]] | None = None
        self._chunks: Iterator[str] | None = None
        self.record_ids: list[int] = []
        self.completed = False

    @property
    def released(self) -> bool:
        return self._lease.closed

    def records(self) -> Iterator[dict[str, Any]]:
        if self._records is None:
            text = self._lease.text
            matched = (
                record
                for record in _iter_records(text)
                if self.definition.matches(record, self.list_fields)
            )
            self._records = self._account(matched)
        yield from self._records

    def _account(self, records: Iterator[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        for record in records:
            self.record_ids.append(int(record["id"]))
            yield record

    def chunks(self) -> Iterator[str]:
        """每读满一批记录就送出一段；首批不等待剩余记录。"""
        if self._chunks is None:
            self._chunks = self._encode()
        yield from self._chunks

    def _encode(self) -> Iterator[str]:
        buffer = [csv_header(self.list_fields)]
        count = 0
        try:
            for record in self.records():
                buffer.append(csv_line(record, self.list_fields))
                count += 1
                if count % CSV_CHUNK_RECORDS == 0:
                    yield "".join(buffer)
                    self.release_lease()
                    buffer.clear()
            if buffer:
                yield "".join(buffer)
            self.completed = True
        finally:
            # 首批送出后即不再持有读取占用；中断时同样立刻归还。
            self.release_lease()

    def release_lease(self) -> None:
        self._lease.release()

    def close(self) -> None:
        self._lease.release()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class ScopeVersionMismatch(RuntimeError):
    """范围确定后记录版本已变化；本次下载必须按确定时的版本重来。"""


def resolve_scope(
    module: str,
    *,
    filters: dict[str, str] | None = None,
    keyword: str | None = None,
    status: str | None = None,
) -> ScopeDefinition:
    """读取入口的共用范围校验：在读取开始时锁定记录版本。"""
    return ScopeDefinition(
        module=module,
        filters=dict(filters or {}),
        keyword=keyword,
        status=status,
        version=store.current_version(module),
    )


def open_scope(definition: ScopeDefinition, list_fields: list[str]) -> ScopeStream:
    """打开共用读取边界；调用方负责 close()。"""
    lease = store.read_lease(definition.module)
    try:
        if lease.revision != definition.version:
            raise ScopeVersionMismatch(
                f"{definition.module} 记录版本已变化，无法复现导出范围"
            )
    except BaseException:
        lease.release()
        raise
    return ScopeStream(definition, list_fields, lease)


def signature(definition: ScopeDefinition, record_ids: list[int]) -> str:
    """范围签名：范围条件 + 确定的记录编号，供审计入口核对原下载范围。"""
    payload = json.dumps(
        {"scope": definition.canonical, "records": record_ids},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return sha256(payload.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# 下载批次回执与证据文件
# ---------------------------------------------------------------------------

_SCHEMA = """
CREATE TABLE IF NOT EXISTS export_batches (
    receipt TEXT PRIMARY KEY,
    module TEXT NOT NULL,
    scope TEXT NOT NULL,
    version TEXT NOT NULL,
    status TEXT NOT NULL,
    record_ids TEXT NOT NULL DEFAULT '[]',
    record_count INTEGER NOT NULL DEFAULT 0,
    filename TEXT,
    created REAL NOT NULL,
    completed REAL,
    audit_id INTEGER
)
"""


def export_dir() -> Path:
    path = Path(os.environ.get("EXPORT_DIR", "runtime/exports"))
    path.mkdir(parents=True, exist_ok=True)
    return path


def evidence_path(receipt: str) -> Path:
    return export_dir() / f"{receipt}.csv"


@contextmanager
def _ledger():
    conn = store.connect()
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    try:
        conn.execute(_SCHEMA)
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")
    finally:
        conn.close()


def start_batch(definition: ScopeDefinition, filename: str) -> str:
    receipt = f"EXP-{uuid4().hex}"
    with _ledger() as db:
        db.execute(
            "INSERT INTO export_batches"
            "(receipt,module,scope,version,status,record_ids,record_count,filename,created)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (
                receipt,
                definition.module,
                json.dumps(definition.canonical, ensure_ascii=False),
                str(definition.version),
                "streaming",
                "[]",
                0,
                filename,
                time.time(),
            ),
        )
    return receipt


def finish_batch(receipt: str, *, complete: bool, record_ids: list[int] | None = None) -> None:
    with _ledger() as db:
        if record_ids is not None:
            db.execute(
                "UPDATE export_batches SET record_ids=?, record_count=? WHERE receipt=?",
                (json.dumps(record_ids), len(record_ids), receipt),
            )
        db.execute(
            "UPDATE export_batches SET status=?, completed=? WHERE receipt=?",
            ("complete" if complete else "partial", time.time() if complete else None, receipt),
        )


def get_batch(receipt: str) -> dict[str, Any] | None:
    with _ledger() as db:
        row = db.execute(
            "SELECT * FROM export_batches WHERE receipt=?", (receipt,)
        ).fetchone()
    if row is None:
        return None
    batch = dict(row)
    batch["scope"] = json.loads(batch["scope"])
    batch["record_ids"] = json.loads(batch["record_ids"])
    batch["signature"] = signature(
        ScopeDefinition(
            module=batch["module"],
            filters=batch["scope"].get("filters") or {},
            keyword=batch["scope"].get("keyword"),
            status=batch["scope"].get("status"),
            version=batch["version"],
        ),
        batch["record_ids"],
    )
    batch["evidence"] = evidence_path(receipt).exists()
    return batch


def claim_signing(receipt: str) -> tuple[str, int | None]:
    """原子占用签收：返回 (状态, 已有审计签收编号)。

    状态为 ``claimed`` 表示本次调用取得了签收权；其余为无需签收的原因。
    """
    with _ledger() as db:
        row = db.execute(
            "SELECT status, audit_id FROM export_batches WHERE receipt=?", (receipt,)
        ).fetchone()
        if row is None:
            return "missing", None
        if row["audit_id"]:
            return "signed", int(row["audit_id"])
        if row["status"] != "complete":
            return row["status"], None
        cursor = db.execute(
            "UPDATE export_batches SET status='signing' WHERE receipt=?"
            " AND status='complete' AND audit_id IS NULL",
            (receipt,),
        )
        return ("claimed" if cursor.rowcount == 1 else "signing"), None


def release_signing(receipt: str) -> None:
    with _ledger() as db:
        db.execute(
            "UPDATE export_batches SET status='complete'"
            " WHERE receipt=? AND status='signing' AND audit_id IS NULL",
            (receipt,),
        )


def complete_signing(receipt: str, audit_id: int) -> None:
    with _ledger() as db:
        db.execute(
            "UPDATE export_batches SET status='signed', audit_id=? WHERE receipt=?",
            (audit_id, receipt),
        )
