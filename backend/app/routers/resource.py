"""统一资源接口：查询、导出、登记和动作按模块 key 分派到领域服务。"""
from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import anyio
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from app.schemas import ActionPayload, ActionResult, EntryPayload, PageResult
from app.services import export, service_for

router = APIRouter(prefix="/api", tags=["业务资源"])


def require_service(module: str):
    service = service_for(module)
    if service is None:
        raise HTTPException(status_code=404, detail=f"未知业务模块：{module}")
    return service


@router.get("/{module}", response_model=PageResult[dict])
def list_entries(
    module: str,
    request: Request,
    keyword: str | None = Query(default=None),
    status: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> PageResult[dict]:
    service = require_service(module)
    filters = {
        key: value.strip()
        for key, value in request.query_params.items()
        if key in service.LIST_FIELDS and value.strip()
    }
    items, total = service.list_entries(
        filters=filters, keyword=keyword, status=status, page=page, size=size)
    return PageResult(items=items, total=total, page=page, size=size)


@router.get("/{module}/export")
def export_entries(
    module: str,
    request: Request,
    keyword: str | None = Query(default=None),
    status: str | None = Query(default=None),
) -> StreamingResponse:
    service = require_service(module)
    filters = {
        key: value.strip()
        for key, value in request.query_params.items()
        if key in service.LIST_FIELDS and value.strip()
    }
    definition = export.resolve_scope(
        module, filters=filters, keyword=keyword, status=status)
    try:
        stream = export.open_scope(definition, service.LIST_FIELDS)
    except export.ScopeVersionMismatch as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    filename = f"{module}.csv"
    # \u4e0b\u8f7d\u6279\u6b21\u56de\u6267\u5728\u5f00\u59cb\u54cd\u5e94\u524d\u767b\u8bb0\uff0c\u5173\u8054\u672c\u6b21\u5bfc\u51fa\u7684\u771f\u5b9e\u8303\u56f4\uff1b
    # \u8bb0\u5f55\u5185\u5bb9\u5728\u9001\u51fa\u8fc7\u7a0b\u4e2d\u6309\u9700\u8bfb\u53d6\u3001\u7f16\u7801\u3002
    receipt = export.start_batch(definition, filename)
    body = _stream_batch(stream, receipt, export.evidence_path(receipt))
    return ExportResponse(
        body,
        receipt=receipt,
        stream=stream,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Export-Receipt": receipt,
        },
    )


class ExportResponse(StreamingResponse):
    """\u6d41\u5f0f\u54cd\u5e94\uff1a\u7f16\u7801\u5b8c\u6210\u4e14\u6b63\u6587\u9001\u51fa\u540e\u624d\u6807\u8bb0\u9001\u8fbe\uff1b\u65ad\u5f00/\u53d6\u6d88\u65f6\u4fdd\u7559 partial\u3002"""

    def __init__(self, *args: Any, receipt: str, stream: export.ScopeStream, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.receipt = receipt
        self.stream = stream

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        try:
            with anyio.CancelScope() as cancel_scope:
                async with anyio.create_task_group() as task_group:

                    async def stream() -> None:
                        await self.stream_response(send)
                        cancel_scope.cancel()

                    async def watch() -> None:
                        await self.listen_for_disconnect(receive)
                        cancel_scope.cancel()

                    task_group.start_soon(stream)
                    task_group.start_soon(watch)
        except OSError:
            pass
        finally:
            # \u56de\u6267\u8bb0\u5f55\u672c\u6b21\u5b9e\u9645\u8bfb\u5230\u7684\u6210\u5458\uff1a\u5b8c\u6574\u9001\u8fbe\u4e3a\u5168\u90e8\u8303\u56f4\uff0c\u4e2d\u65ad\u5219\u4e3a\u5df2\u8bfb\u90e8\u5206\u3002
            export.finish_batch(
                self.receipt,
                complete=self.stream.completed,
                record_ids=self.stream.record_ids,
            )


async def _stream_batch(
    stream: export.ScopeStream, receipt: str, evidence: Path
) -> AsyncIterator[str]:
    """\u8bfb\u53d6\u8bb0\u5f55\u3001\u7f16\u7801\u5e76\u9001\u51fa\uff1b\u65ad\u5f00\u6216\u51fa\u9519\u65f6\u7acb\u5373\u91ca\u653e\u8bfb\u53d6\u5360\u7528\u3002"""
    try:
        with evidence.open("w", encoding="utf-8", newline="") as handle:
            for chunk in stream.chunks():
                handle.write(chunk)
                yield chunk
    finally:
        # \u751f\u6210\u5668\u88ab\u53d6\u6d88\uff08\u5ba2\u6237\u7aef\u65ad\u5f00\uff09\u6216\u7f16\u7801\u5931\u8d25\u65f6\u540c\u6837\u8d70\u5230\u8fd9\u91cc\u3002
        stream.close()

@router.get("/{module}/{entry_id}", response_model=dict)
def get_entry(module: str, entry_id: int) -> dict[str, Any]:
    service = require_service(module)
    entry = service.get_entry(entry_id)
    if entry is None:
        raise HTTPException(status_code=404, detail=f"{service.ENTITY} {entry_id} 不存在或已归档")
    return entry


@router.post("/{module}", response_model=ActionResult)
def create_entry(module: str, payload: EntryPayload) -> ActionResult:
    service = require_service(module)
    entry, missing = service.create_entry(payload.values)
    if missing:
        return ActionResult(ok=False, message=f"缺少必填字段：{'、'.join(missing)}")
    return ActionResult(ok=True, message=f"{service.ENTITY}已登记", entry=entry)


@router.post("/{module}/{entry_id}/actions", response_model=ActionResult)
def run_action(module: str, entry_id: int, payload: ActionPayload) -> ActionResult:
    service = require_service(module)
    entry, message = service.run_action(entry_id, payload.action.strip())
    return ActionResult(ok=entry is not None, message=message, entry=entry)
