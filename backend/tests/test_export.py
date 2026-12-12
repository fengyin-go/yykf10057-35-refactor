"""导出下载与审计签收：范围锁定、流式送出、断线释放、按原范围签收。"""

import asyncio
import csv
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.main import app
from app.services import export
from app.store import store


def seed_reports(total: int) -> None:
    with store.edit("report"):
        rows = store.rows("report")
        for entry_id in range(4, total + 1):
            rows.append(
                {
                    "id": entry_id,
                    "status": "已确认",
                    "pending": False,
                    "abnormal": False,
                    "任务编号": f"TASK-{entry_id}",
                    "校验行数": "10",
                    "通过行数": "9",
                    "异常行数": "1",
                    "登记编号": f"RPT-{entry_id}",
                    "负责人": "pipeline",
                    "生效版本": "1.0",
                    "附注": "=SUM(A1)",
                }
            )


async def call(method, path, body=b"", abort_after_first_chunk=False):
    sent = {"status": 0, "headers": {}, "body": b"", "complete": False}
    delivered = False
    first_chunk = asyncio.Event()

    async def receive():
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        if abort_after_first_chunk:
            await first_chunk.wait()
            await asyncio.sleep(0.02)
            return {"type": "http.disconnect"}
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            sent["status"] = message["status"]
            sent["headers"] = {
                key.decode().lower(): value.decode() for key, value in message["headers"]
            }
        elif message["type"] == "http.response.body":
            sent["body"] += message.get("body", b"")
            if not message.get("more_body"):
                sent["complete"] = True
            else:
                first_chunk.set()
                if abort_after_first_chunk and len(sent["body"]) > 512:
                    await asyncio.sleep(30)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1),
        "server": ("127.0.0.1", 80),
    }
    await asyncio.wait_for(app(scope, receive, send), timeout=10)
    return sent


class ExportSigningTests(unittest.TestCase):
    def setUp(self):
        temp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "WORKBENCH_DB": str(temp / "workbench.sqlite3"),
                    "EXPORT_DIR": str(temp / "exports"),
                },
            )
        )
        seed_reports(600)

    def run_async(self, coroutine):
        return asyncio.run(coroutine)

    def test_streamed_csv_keeps_columns_and_escaping(self):
        response = self.run_async(call("GET", "/api/report/export"))
        self.assertEqual(response["status"], 200)
        self.assertTrue(response["complete"])
        self.assertTrue(response["body"].startswith("﻿".encode("utf-8")))
        rows = list(csv.reader(io.StringIO(response["body"].decode("utf-8-sig"))))
        self.assertEqual(
            rows[0],
            ["id", "任务编号", "校验行数", "通过行数", "异常行数",
             "登记编号", "负责人", "生效版本", "附注", "status"],
        )
        self.assertEqual(rows[4][8], "'=SUM(A1)")
        self.assertEqual([int(row[0]) for row in rows[1:]], list(range(1, 601)))
        batch = export.get_batch(response["headers"]["x-export-receipt"])
        self.assertEqual(batch["status"], "complete")
        self.assertEqual(batch["record_ids"], list(range(1, 601)))

    def test_scope_keeps_withdrawn_and_excludes_new_reports(self):
        definition = export.resolve_scope("report")
        stream = export.open_scope(definition, ["任务编号"])
        first = next(stream.chunks())

        # 下载途中：报告 7 撤回，又登记报告 601。
        with store.edit("report"):
            rows = store.rows("report")
            next(row for row in rows if row["id"] == 7)["status"] = "已撤回"
            rows.append(
                {
                    "id": 601, "status": "已确认", "pending": False, "abnormal": False,
                    "任务编号": "TASK-601", "校验行数": "1", "通过行数": "1",
                    "异常行数": "0", "登记编号": "RPT-601", "负责人": "pipeline",
                    "生效版本": "1.0", "附注": "",
                }
            )

        rows = list(csv.reader(io.StringIO(first + "".join(stream.chunks()))))
        stream.close()
        ids = [int(row[0]) for row in rows[1:]]
        self.assertIn(7, ids)
        self.assertEqual(next(row for row in rows[1:] if row[0] == "7")[-1], "已确认")
        self.assertNotIn(601, ids)
        self.assertNotIn(7, [int(row[0]) for row in rows[1:] if row[-1] == "已撤回"])

        # 下一次下载才带上新登记的报告。
        later = self.run_async(call("GET", "/api/report/export"))
        later_rows = list(csv.reader(io.StringIO(later["body"].decode("utf-8-sig"))))
        self.assertIn("601", [row[0] for row in later_rows[1:]])

    def test_abort_marks_partial_and_releases_reader(self):
        response = self.run_async(
            call("GET", "/api/report/export", abort_after_first_chunk=True)
        )
        self.assertFalse(response["complete"])
        against = export.get_batch(response["headers"]["x-export-receipt"])
        self.assertEqual(against["status"], "partial")
        self.assertLess(
            export.evidence_path(against["receipt"]).stat().st_size,
            len(self.run_async(call("GET", "/api/report/export"))["body"]),
        )
        # 值班员可立即撤回，不被中断的读取占用卡住。
        with store.edit("report"):
            store.rows("report")[0]["status"] = "已撤回"
        self.assertEqual(store.find("report", 1)["status"], "已撤回")

    def test_partial_download_cannot_be_signed(self):
        response = self.run_async(
            call("GET", "/api/report/export", abort_after_first_chunk=True)
        )
        receipt = response["headers"]["x-export-receipt"]
        result = json.loads(
            self.run_async(
                call("POST", f"/api/audit/receipt/{receipt}/sign", body=response["body"])
            )["body"]
        )
        self.assertFalse(result["ok"])
        self.assertIn("尚未收到完整文件", result["message"])

    def test_completed_download_can_be_signed_from_original_file(self):
        response = self.run_async(call("GET", "/api/report/export"))
        receipt = response["headers"]["x-export-receipt"]

        # 答复丢失：审计岗按回执取回原文件后签收。
        original = self.run_async(call("GET", f"/api/audit/receipt/{receipt}/file"))
        result = json.loads(
            self.run_async(
                call("POST", f"/api/audit/receipt/{receipt}/sign", body=original["body"])
            )["body"]
        )
        self.assertTrue(result["ok"])
        audit_id = result["entry"]["audit_id"]

        again = json.loads(
            self.run_async(
                call("POST", f"/api/audit/receipt/{receipt}/sign", body=original["body"])
            )["body"]
        )
        self.assertFalse(again["ok"])
        self.assertTrue(again["entry"]["duplicate"])
        signatures = [
            row for row in store.rows("audit")
            if row.get("登记编号") == f"SIGN-{receipt}"
        ]
        self.assertEqual(len(signatures), 1)
        self.assertEqual(export.get_batch(receipt)["audit_id"], audit_id)

    def test_signature_checks_original_scope_not_latest_records(self):
        response = self.run_async(call("GET", "/api/report/export"))
        receipt = response["headers"]["x-export-receipt"]
        signed_range = export.get_batch(receipt)["record_ids"]

        # 下载完成后报告表又变了，签收仍按原范围核对。
        with store.edit("report"):
            store.rows("report")[0]["status"] = "已撤回"

        # 按最新表重导出的文件与本次回执不符，不予签收。
        latest = self.run_async(call("GET", "/api/report/export"))
        mismatch = json.loads(
            self.run_async(
                call("POST", f"/api/audit/receipt/{receipt}/sign",
                     body=latest["body"].replace(b"TASK-601", b"TASK-999"))
            )["body"]
        )
        self.assertFalse(mismatch["ok"])

        result = json.loads(
            self.run_async(
                call("POST", f"/api/audit/receipt/{receipt}/sign", body=response["body"])
            )["body"]
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["entry"]["received_count"], len(signed_range))


if __name__ == "__main__":
    unittest.main()
