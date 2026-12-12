"""Durable module records; a write transaction holds its snapshot through validation."""

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import sqlite3

from app.seed import SEED_ROWS


class ReadLease:
    """一条持有中的只读记录事务；释放后并发写不再被本读取占用。

    范围已在读取开始时按记录版本锁定，因此占用只需维持到首批内容送出；
    之后由 `release()` 提前释放，让撤回等写入立即可执行。
    """

    def __init__(self, conn, revision, text):
        self._conn = conn
        self.revision = revision
        self._text = text
        self._closed = False

    @property
    def text(self):
        return self._text

    @property
    def closed(self):
        return self._closed

    def release(self):
        """结束只读事务并归还连接，保留已取得的记录文本。"""
        if not self._closed:
            self._closed = True
            try:
                self._conn.execute("COMMIT")
            finally:
                self._conn.close()

    def close(self):
        self.release()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


class Store:
    """记录台账。

    `modules` 保存各模块的 JSON 数组，`module_revisions` 记录每次写入后的
    新版本号。导出的范围校验只比较版本号，不比对整份内容。
    """

    def __init__(self):
        self.active = ContextVar("workbench_transaction", default=None)
        self._initialised: Path | None = None

    @property
    def path(self):
        return Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))

    def connect(self):
        self._ensure()
        return sqlite3.connect(self.path, timeout=10)

    def _ensure(self):
        """按当前 WORKBENCH_DB 初始化表结构与示例数据（每个库只做一次）。"""
        path = self.path
        if self._initialised == path:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=10)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS module_revisions ("
                "name TEXT PRIMARY KEY, revision INTEGER NOT NULL)"
            )
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [
                    (name, json.dumps(rows, ensure_ascii=False))
                    for name, rows in SEED_ROWS.items()
                ],
            )
            db.executemany(
                "INSERT OR IGNORE INTO module_revisions VALUES (?,?)",
                [(name, 0) for name in SEED_ROWS],
            )
        self._initialised = path

    def read_connect(self):
        """独立读取连接；WAL 下读事务不阻塞撤回等写入。"""
        self._ensure()
        return sqlite3.connect(
            self.path, timeout=10, check_same_thread=False, isolation_level=None
        )

    @staticmethod
    def revision(db, module):
        row = db.execute(
            "SELECT revision FROM module_revisions WHERE name=?", (module,)
        ).fetchone()
        return int(row[0]) if row else 0

    @staticmethod
    def _bump(db, module):
        db.execute(
            "INSERT INTO module_revisions(name,revision) VALUES (?,1)"
            " ON CONFLICT(name) DO UPDATE SET revision=revision+1",
            (module,),
        )

    def current_version(self, module):
        """一次性读取当前记录版本。"""
        with closing(self.read_connect()) as db:
            db.execute("BEGIN")
            revision = self.revision(db, module)
            db.execute("COMMIT")
        return revision

    def snapshot(self, module):
        """记录读取边界（一次性）：返回版本标识与原始记录文本。"""
        with closing(self.read_connect()) as db:
            db.execute("BEGIN")
            revision = self.revision(db, module)
            row = db.execute(
                "SELECT records FROM modules WHERE name=?", (module,)
            ).fetchone()
            db.execute("COMMIT")
        return revision, (row[0] if row else "[]")

    def read_lease(self, module):
        """记录读取边界（持有占用）：读取期间保持只读事务，release() 立即释放。"""
        conn = self.read_connect()
        try:
            conn.execute("BEGIN")
            revision = self.revision(conn, module)
            row = conn.execute(
                "SELECT records FROM modules WHERE name=?", (module,)
            ).fetchone()
        except Exception:
            conn.close()
            raise
        return ReadLease(conn, revision, row[0] if row else "[]")

    @contextmanager
    def edit(self, module):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            records = self.read(db, module)
            token = self.active.set((db, module, records))
            try:
                yield
                db.execute(
                    "UPDATE modules SET records=? WHERE name=?",
                    (json.dumps(records, ensure_ascii=False), module),
                )
                self._bump(db, module)
            finally:
                self.active.reset(token)

    @staticmethod
    def read(db, module):
        row = db.execute(
            "SELECT records FROM modules WHERE name=?", (module,)
        ).fetchone()
        return json.loads(row[0]) if row else []

    def module_names(self):
        return sorted(SEED_ROWS)

    def rows(self, module):
        active = self.active.get()
        if active:
            db, current, records = active
            return records if module == current else self.read(db, module)
        with closing(self.connect()) as db:
            return self.read(db, module)

    def find(self, module, entry_id):
        return next((row for row in self.rows(module) if row["id"] == entry_id), None)

    def overview(self):
        with closing(self.connect()) as db:
            modules = []
            for key, encoded in db.execute(
                "SELECT name, records FROM modules ORDER BY name"
            ):
                rows = json.loads(encoded)
                modules.append(
                    dict(
                        name=key,
                        created=len(rows),
                        pending=sum(bool(r.get("pending")) for r in rows),
                        abnormal=sum(bool(r.get("abnormal")) for r in rows),
                    )
                )
        cards = [{"label": "业务模块", "value": len(modules)}]
        for field, label in [
            ("created", "记录总数"),
            ("pending", "待处理"),
            ("abnormal", "异常量"),
        ]:
            cards.append({"label": label, "value": sum(row[field] for row in modules)})
        return {"cards": cards, "modules": modules}


store = Store()
