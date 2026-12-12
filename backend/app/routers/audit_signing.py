"""审计签收入口：上传实际收到的完整原文件，核对原下载范围后签收。

- 签发回执时按本次导出的真实报告范围留档；签收以该范围为凭据，
  不按当时最新的报告表推断“是否收到”。
- 未完整送达的下载只有部分证据，不能签收。
- 重复上传同一文件不会新建第二件审计签收。
"""

from __future__ import annotations

import csv
import io
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response

from app.schemas import ActionResult
from app.services import export, service_for

router = APIRouter(prefix="/api/audit", tags=["审计签收"])

MAX_UPLOAD_BYTES = 64 * 1024 * 1024


@router.get("/caption/{receipt}")
def caption(receipt: str) -> dict[str, Any]:
    """下载批次回执：范围、成员、签名与送达状态。"""
    batch = export.get_batch(receipt)
    if batch is None:
        raise HTTPException(status_code=404, detail=f"下载批次 {receipt} 不存在")
    return {
        "receipt": batch["receipt"],
        "module": batch["module"],
        "status": batch["status"],
        "delivered": batch["status"] in ("complete", "signing", "signed"),
        "record_count": batch["record_count"],
        "record_ids": batch["record_ids"],
        "scope": batch["scope"],
        "signature": batch["signature"],
        "filename": batch["filename"],
        "audit_id": batch["audit_id"],
    }


def _received(csv_bytes: bytes, list_fields: list[str]) -> tuple[list[int], Any]:
    """解析审计岗上传的原文件；内容形态须与下载格式一致。"""
    try:
        text = csv_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise HTTPException(status_code=422, detail="上传文件不是 UTF-8 编码的 CSV") from error
    reader = csv.reader(io.StringIO(text, newline=""))
    rows = list(reader)
    if not rows:
        raise HTTPException(status_code=422, detail="上传文件为空")
    expected = ["id", *list_fields, "status"]
    if rows[0] != expected:
        raise HTTPException(status_code=422, detail="上传文件的列与原下载不一致")
    ids: list[int] = []
    for row in rows[1:]:
        if len(row) != len(expected):
            raise HTTPException(status_code=422, detail="上传文件的行宽与表头不一致")
        try:
            ids.append(int(row[0]))
        except ValueError as error:
            raise HTTPException(
                status_code=422, detail=f"无法识别的记录编号：{row[0]}"
            ) from error
    if len(ids) != len(set(ids)):
        raise HTTPException(status_code=422, detail="上传文件包含重复记录")
    return ids, rows


@router.post("/receipt/{receipt}/sign")
async def sign(receipt: str, request: Request) -> ActionResult:
    """上传完整原文件签收；只核对原下载范围，不读取最新报告表。"""
    batch = export.get_batch(receipt)
    if batch is None:
        raise HTTPException(status_code=404, detail=f"下载批次 {receipt} 不存在")

    scope_service = service_for(batch["module"])
    if scope_service is None:
        raise HTTPException(status_code=409, detail="该批次所属模块已不可用")
    audit_service = service_for("audit")

    body = await request.body()
    if not body:
        raise HTTPException(status_code=422, detail="请上传实际收到的完整原文件")
    if len(body) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="上传文件超出大小限制")

    # 先看本次下载是否完整送达：未送达时明确答复“尚未收到完整文件”，
    # 不拿它去和范围比对，也不读取最新报告表。
    delivery = export.get_batch(receipt)
    if delivery["status"] not in ("complete", "signing", "signed"):
        return ActionResult(
            ok=False,
            message="下载已中断，尚未收到完整文件"
            if delivery["status"] == "partial"
            else "尚未收到完整文件",
            entry={
                "receipt": receipt,
                "delivered": False,
                "status": delivery["status"],
                "resolution": "export",
            },
        )

    received_ids, _ = _received(body, scope_service.LIST_FIELDS)
    expected = batch["record_ids"]
    if received_ids == expected[: len(received_ids)] and len(received_ids) < len(expected):
        # 只拿到了首批内容：明确答复尚未收到完整文件。
        return ActionResult(
            ok=False,
            message="下载已中断，尚未收到完整文件",
            entry={
                "receipt": receipt,
                "delivered": False,
                "status": batch["status"],
                "expected_count": len(expected),
                "received_count": len(received_ids),
                "resolution": "export",
            },
        )
    if sorted(received_ids) != sorted(expected):
        missing = len(set(expected) - set(received_ids))
        extra = len(set(received_ids) - set(expected))
        return ActionResult(
            ok=False,
            message=(
                f"上传文件与原下载范围不一致：缺 {missing} 条、多 {extra} 条；"
                "请上传实际收到的完整原文件"
            ),
            entry={
                "receipt": receipt,
                "delivered": False,
                "expected_count": len(expected),
                "received_count": len(received_ids),
                "resolution": "export",
            },
        )
    evidence = export.evidence_path(receipt)
    if evidence.exists() and evidence.read_bytes() != body:
        return ActionResult(
            ok=False,
            message="上传文件与原下载证据不一致，签收未完成",
            entry={
                "receipt": receipt,
                "delivered": False,
                "resolution": "export",
            },
        )

    status, audit_id = export.claim_signing(receipt)
    if status == "signed":
        return ActionResult(
            ok=False,
            message=f"该批次已签收，审计签收编号 {audit_id}；重复上传不新建签收",
            entry={
                "receipt": receipt,
                "audit_id": audit_id,
                "resolution": "audit",
                "duplicate": True,
            },
        )
    if status == "signing":
        return ActionResult(
            ok=False,
            message="该批次的签收正在处理中，请稍后查询",
            entry={"receipt": receipt, "resolution": "audit", "duplicate": True},
        )
    if status != "claimed":
        return ActionResult(
            ok=False,
            message="尚未收到完整文件",
            entry={
                "receipt": receipt,
                "delivered": False,
                "status": status,
                "resolution": "export",
            },
        )

    try:
        entry, missing = audit_service.create_signing_entry(
            receipt=receipt,
            batch=batch,
            received_ids=received_ids,
        )
        if missing or entry is None:
            export.release_signing(receipt)
            return ActionResult(
                ok=False,
                message=f"缺少必填字段：{'、'.join(missing or [])}",
                entry={"receipt": receipt, "resolution": "export"},
            )
        export.complete_signing(receipt, int(entry["id"]))
    except BaseException:
        export.release_signing(receipt)
        raise

    return ActionResult(
        ok=True,
        message=f"审计签收完成：批次 {receipt}，{len(received_ids)} 条记录",
        entry={
            "receipt": receipt,
            "batch_receipt": {
                "receipt": receipt,
                "module": batch["module"],
                "scope": batch["scope"],
                "signature": batch["signature"],
                "record_count": len(expected),
                "status": "signed",
            },
            "audit_id": entry["id"],
            "audit": entry,
            "received_count": len(received_ids),
        },
    )


@router.get("/receipt/{receipt}/file")
def original_file(receipt: str) -> Response:
    """审计岗按回执取回原文件（完整送达后才提供）。"""
    batch = export.get_batch(receipt)
    if batch is None:
        raise HTTPException(status_code=404, detail=f"下载批次 {receipt} 不存在")
    if batch["status"] not in ("complete", "signing", "signed"):
        raise HTTPException(status_code=409, detail="尚未收到完整文件，无法提供原文件")
    path = export.evidence_path(receipt)
    return Response(
        content=path.read_bytes(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{batch["filename"]}"'},
    )
