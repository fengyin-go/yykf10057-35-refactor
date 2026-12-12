"""操作审计领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。"""
from __future__ import annotations

import json
import time
from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class AuditService(BaseModuleService):
    MODULE = "audit"
    ENTITY = "操作审计"
    OPERATION_TERM = "确认审计"
    ACTION_HOLD = None
    LIST_FIELDS = ["操作时间", "操作类型", "操作人员", "影响任务", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["操作时间", "操作类型", "操作人员"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认审计": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def signing_reference(receipt: str) -> str:
        return f"SIGN-{receipt}"

    def find_signing(self, receipt: str) -> dict[str, Any] | None:
        reference = self.signing_reference(receipt)
        return next(
            (row for row in store.rows(self.MODULE) if row.get("登记编号") == reference),
            None,
        )

    def create_signing_entry(
        self,
        *,
        receipt: str,
        batch: dict[str, Any],
        received_ids: list[int],
        operator: str = "审计岗",
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """按原下载范围登记审计签收；同一批次只登记一件。"""
        existing = self.find_signing(receipt)
        if existing is not None:
            return existing, []
        note = json.dumps(
            {
                "回执": receipt,
                "模块": batch["module"],
                "范围": batch["scope"],
                "签名": batch["signature"],
                "收到记录数": len(received_ids),
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        with store.edit(self.MODULE):
            double_checked = self.find_signing(receipt)
            if double_checked is not None:
                return double_checked, []
            entry, missing = self._create_entry(
                {
                    "操作时间": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "操作类型": "导出签收",
                    "操作人员": operator,
                    "影响任务": receipt,
                    "登记编号": self.signing_reference(receipt),
                    "负责人": operator,
                    "生效版本": "1.0",
                    "附注": note,
                }
            )
            if entry is not None:
                entry["status"] = "已确认"
                entry["pending"] = False
                entry["abnormal"] = len(received_ids) != batch["record_count"]
            return entry, missing
