"""SQLite 持久化层（aiosqlite，WAL 模式）。

存储三类数据：
- builds：构建主档（组路径、组 ID、生命周期状态、最终结论，结论可重算）
- readings：每一次有效读数（只存与开工组同 ID 的读数，换组读数绝不入库）
- events：通知与采样过程中的异常/审计事件（重复通知、换组、删组、计数回退等）

读数表 append-only：任何重复通知都不会 UPDATE/DELETE 既有读数，
因此重复 start 不可能重置基线或结论。
"""

from __future__ import annotations

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS builds (
    build_id        TEXT PRIMARY KEY,
    cgroup_path     TEXT,
    cgroup_id       INTEGER,
    started_at      TEXT,
    finished_at     TEXT,
    start_notified  INTEGER NOT NULL DEFAULT 0,
    finish_notified INTEGER NOT NULL DEFAULT 0,
    status          TEXT,
    reason_code     TEXT,
    reason          TEXT,
    baseline_oom_kill INTEGER,
    max_oom_kill    INTEGER,
    evidence_files  TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS readings (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    build_id    TEXT NOT NULL,
    kind        TEXT NOT NULL,           -- start / sample / finish
    source      TEXT NOT NULL,           -- notification / sampler
    cgroup_path TEXT NOT NULL,
    cgroup_id   INTEGER NOT NULL,
    oom_kill    INTEGER NOT NULL,
    raw_content TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (build_id) REFERENCES builds(build_id)
);
CREATE INDEX IF NOT EXISTS idx_readings_build ON readings(build_id, id);

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    build_id    TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    cgroup_path TEXT,
    cgroup_id   INTEGER,
    detail      TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (build_id) REFERENCES builds(build_id)
);
CREATE INDEX IF NOT EXISTS idx_events_build ON events(build_id, id);
"""


class Database:
    def __init__(self, path: str):
        self._path = path
        self._db: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        import os

        parent = os.path.dirname(os.path.abspath(self._path))
        os.makedirs(parent, exist_ok=True)
        self._db = await aiosqlite.connect(self._path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA foreign_keys=ON")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.executescript(SCHEMA)
        await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._db is not None, "Database 尚未 connect()"
        return self._db

    # ---------- builds ----------

    async def ensure_build(self, build_id: str) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO builds(build_id) VALUES (?)", (build_id,)
        )
        await self.conn.commit()

    async def get_build(self, build_id: str) -> aiosqlite.Row | None:
        async with self.conn.execute(
            "SELECT * FROM builds WHERE build_id=?", (build_id,)
        ) as cur:
            return await cur.fetchone()

    async def list_builds(self) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM builds ORDER BY rowid DESC"
        ) as cur:
            return list(await cur.fetchall())

    async def list_active_build_ids(self) -> list[str]:
        async with self.conn.execute(
            "SELECT build_id FROM builds WHERE finished_at IS NULL ORDER BY rowid"
        ) as cur:
            rows = await cur.fetchall()
        return [r["build_id"] for r in rows]

    async def mark_lifecycle(
        self, build_id: str, lifecycle: str, cgroup_path: str, cgroup_id: int
    ) -> None:
        if lifecycle == "start":
            await self.conn.execute(
                """
                UPDATE builds SET
                    cgroup_path=COALESCE(cgroup_path, ?),
                    cgroup_id=COALESCE(cgroup_id, ?),
                    started_at=COALESCE(started_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    start_notified=1
                WHERE build_id=?
                """,
                (cgroup_path, cgroup_id, build_id),
            )
        else:
            await self.conn.execute(
                """
                UPDATE builds SET
                    finished_at=COALESCE(finished_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    finish_notified=1
                WHERE build_id=?
                """,
                (build_id,),
            )
        await self.conn.commit()

    async def update_conclusion(
        self,
        build_id: str,
        status: str,
        reason_code: str | None,
        reason: str,
        baseline: int | None,
        maximum: int | None,
        evidence_files: str,
    ) -> None:
        await self.conn.execute(
            """
            UPDATE builds SET status=?, reason_code=?, reason=?,
                baseline_oom_kill=?, max_oom_kill=?, evidence_files=?
            WHERE build_id=?
            """,
            (status, reason_code, reason, baseline, maximum, evidence_files, build_id),
        )
        await self.conn.commit()

    # ---------- readings（append-only）----------

    async def insert_reading(
        self,
        build_id: str,
        kind: str,
        source: str,
        cgroup_path: str,
        cgroup_id: int,
        oom_kill: int,
        raw_content: str,
    ) -> int:
        cur = await self.conn.execute(
            """
            INSERT INTO readings(build_id, kind, source, cgroup_path, cgroup_id,
                                 oom_kill, raw_content)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (build_id, kind, source, cgroup_path, cgroup_id, oom_kill, raw_content),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def list_readings(self, build_id: str) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM readings WHERE build_id=? ORDER BY id", (build_id,)
        ) as cur:
            return list(await cur.fetchall())

    # ---------- events ----------

    async def insert_event(
        self,
        build_id: str,
        event_type: str,
        detail: str,
        cgroup_path: str | None = None,
        cgroup_id: int | None = None,
    ) -> int:
        cur = await self.conn.execute(
            """
            INSERT INTO events(build_id, event_type, cgroup_path, cgroup_id, detail)
            VALUES (?, ?, ?, ?, ?)
            """,
            (build_id, event_type, cgroup_path, cgroup_id, detail),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def list_events(self, build_id: str) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM events WHERE build_id=? ORDER BY id", (build_id,)
        ) as cur:
            return list(await cur.fetchall())
