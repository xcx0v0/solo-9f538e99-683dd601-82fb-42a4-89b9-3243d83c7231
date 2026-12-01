"""真实 PostgreSQL 集成测试（需 docker compose 环境）。

前置：docker compose up -d 后，在 api 容器内运行：
    python -m unittest tests.test_integration_pg -v
或本机（有 psycopg 且能连到 5432 时）：
    PG_DSN=postgresql://backup:backup@localhost:5432/appdb \
        python -m unittest tests.test_integration_pg -v

与离线测试的区别：这里验证的是真实 PG 的
  - pg_export_snapshot / SET TRANSACTION SNAPSHOT 同快照语义；
  - 备份期间业务写入对快照不可见；
  - 导出连接硬关闭后补读可恢复；
  - pg_terminate_backend 干掉 holder 后整单失败；
  - 增量复用：语句级触发器只计已提交写入，判定在快照事务内完成：
    连续备份复用、已提交写入只 COPY 变更表、回滚/未提交不妨碍复用、
    取快照后提交写入本单照复用、找不到旧包/CSV 读不完整回退 COPY、
    表被 DROP 重建后兜底 COPY 且触发器自动重挂。
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.manager import BackupManager, SnapshotInvalidError  # noqa: E402
from app.models import EXPORT_TABLES, JobStatus, TableStatus  # noqa: E402
from app.pg_backend import PgBackend  # noqa: E402

DSN = os.environ.get("PG_DSN", "postgresql://backup:backup@db:5432/appdb")
WINDOW = float(os.environ.get("RETRY_WINDOW_SECONDS", "30"))


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class PgIntegrationCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.mkdtemp(prefix="backup-pg-it-")
        cls.backend = PgBackend(DSN)
        # 安装写入计数元数据 + 触发器（幂等）；API 启动时也会做同样的事
        asyncio.run(cls.backend.ensure_tracking(EXPORT_TABLES.values()))
        assert cls.backend.tracking_ready, "写入计数元数据安装失败"
        cls.mgr = BackupManager(
            cls.backend, backup_dir=cls.tmp,
            retry_window_seconds=WINDOW, sweep_interval=0.2,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    async def _table_count(self, table: str) -> int:
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT count(*) FROM {table}")
                return (await cur.fetchone())[0]
        finally:
            await conn.close()

    async def _business_write(self) -> None:
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT demo_business_write(3, 50)")
            await conn.commit()
        finally:
            await conn.close()

    async def _write_orders_only(self, n: int = 1) -> None:
        """只写 publish_orders 并提交（用于验证"只 COPY 变更表"）。"""
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO publish_orders(order_id, order_no, channel, status)
                    SELECT m.max_id + g, 'PO-IT-' || (m.max_id + g), 'web', 'PUBLISHED'
                    FROM (SELECT COALESCE(MAX(order_id), 0) AS max_id
                          FROM publish_orders) m,
                         generate_series(1, %s) AS g
                    """,
                    (n,),
                )
            await conn.commit()
        finally:
            await conn.close()

    async def _new_published_job(self):
        """造一单成功备份，使其 ZIP 成为最新发布（后续用例的复用来源）。"""
        job = await self.mgr.create_job()
        await _wait_done(job, 30)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertIsNotNone(job.zip_path)
        return job

    # ---------------- 原有快照/断线语义 ----------------

    @async_test
    async def test_pg_snapshot_isolates_concurrent_writes(self):
        await self.mgr.start()
        orders_before = await self._table_count("publish_orders")
        details_before = await self._table_count("publish_order_details")

        job = await self.mgr.create_job()
        # 导出期间制造业务写入
        await self._business_write()
        await self._business_write()

        await _wait_done(job, 30)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # CSV 行数 = 建单瞬间的行数，不含备份期间的 6 张新单/300 条新明细
        orders_csv = _count_data_rows(job.tables["orders"].csv_path)
        details_csv = _count_data_rows(job.tables["details"].csv_path)
        self.assertEqual(orders_csv, orders_before)
        self.assertEqual(details_csv, details_before)

        # 库内新数据确实已提交（业务写入照常）
        self.assertEqual(await self._table_count("publish_orders"), orders_before + 6)
        self.assertEqual(
            await self._table_count("publish_order_details"), details_before + 300
        )

        # holder 已释放：快照 id 不应还能被 SET TRANSACTION SNAPSHOT
        from psycopg import sql as _sql
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                with self.assertRaises(Exception):
                    await cur.execute(
                        _sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                            _sql.Literal(job.snapshot_id)
                        )
                    )
                await cur.execute("ROLLBACK")
        finally:
            await conn.close()

        # ZIP 内容齐备：两份 CSV + manifest.json
        with zipfile.ZipFile(self.mgr.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(
                sorted(zf.namelist()), ["details.csv", "manifest.json", "orders.csv"]
            )

    @async_test
    async def test_pg_disconnect_retry_uses_same_snapshot(self):
        job = await self.mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, 30)
        self.assertIn("断线", job.tables["details"].last_error)

        snapshot_before = job.snapshot_id
        await self.mgr.retry_table(job.job_id, "details")
        await _wait_done(job, 30)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(job.snapshot_id, snapshot_before)
        # orders 全程最多导一次（无变更时直接复用，一次都不导）
        self.assertLessEqual(job.tables["orders"].attempts, 1)

    @async_test
    async def test_pg_kill_snapshot_fails_whole_job(self):
        job = await self.mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, 30)
        await self.mgr.kill_snapshot(job.job_id)
        self.assertIs(job.status, JobStatus.FAILED)
        with self.assertRaises(SnapshotInvalidError):
            await self.mgr.retry_table(job.job_id, "details")

    # ---------------- 增量复用 ----------------

    @async_test
    async def test_pg_reuse_chain_and_complete_zip(self):
        """连续备份：无写入时整单复用最新发布的 ZIP，且每单 ZIP 独立完整。"""
        job1 = await self._new_published_job()

        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        self.assertEqual(job2.reuse_source_job_id, job1.job_id)
        for name, t in job2.tables.items():
            self.assertEqual(t.action, "reused", f"{name} 应复用")
            self.assertEqual(t.attempts, 0, f"{name} 不应发起 COPY")
            self.assertEqual(t.reuse_source_job_id, job1.job_id)
        # 复用的 CSV 与上一单字节一致
        for name in job2.tables:
            with open(job1.tables[name].csv_path, "rb") as a, \
                    open(job2.tables[name].csv_path, "rb") as b:
                self.assertEqual(a.read(), b.read())
        # 每单 ZIP 独立完整：两份 CSV + manifest，manifest 标明 reused
        with zipfile.ZipFile(self.mgr.zip_path_if_ready(job2.job_id)) as zf:
            self.assertEqual(
                sorted(zf.namelist()), ["details.csv", "manifest.json", "orders.csv"]
            )
            manifest = json.loads(zf.read("manifest.json"))
        self.assertEqual(manifest["reuse_source_job_id"], job1.job_id)
        for name in ("orders", "details"):
            self.assertEqual(manifest["tables"][name]["action"], "reused")
            self.assertEqual(manifest["tables"][name]["source_job_id"], job1.job_id)

        # 第三单从第二单（也是复用单）继续复用
        job3 = await self.mgr.create_job()
        await _wait_done(job3, 30)
        self.assertEqual(job3.reuse_source_job_id, job2.job_id)
        for t in job3.tables.values():
            self.assertEqual(t.action, "reused")

    @async_test
    async def test_pg_committed_write_copies_only_changed_table(self):
        """两单之间只提交 orders 的写入：orders 实际 COPY，details 复用。"""
        await self._new_published_job()
        await self._write_orders_only(2)
        orders_count = await self._table_count("publish_orders")

        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        self.assertEqual(job2.tables["orders"].action, "copied")
        self.assertEqual(job2.tables["orders"].attempts, 1)
        self.assertEqual(job2.tables["orders"].rows_exported, orders_count)
        self.assertEqual(job2.tables["details"].action, "reused")
        self.assertEqual(job2.tables["details"].attempts, 0)

    @async_test
    async def test_pg_rolledback_write_keeps_reuse(self):
        """已回滚的写入不计数：下一单仍然整单复用。"""
        await self._new_published_job()

        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO publish_orders(order_id, order_no, channel, status)
                    SELECT COALESCE(MAX(order_id), 0) + 1, 'PO-RB-1', 'web', 'PUBLISHED'
                    FROM publish_orders
                    """
                )
            await conn.rollback()  # 回滚：计数与数据都不生效
        finally:
            await conn.close()

        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        for name, t in job2.tables.items():
            self.assertEqual(t.action, "reused", f"{name} 应复用（回滚不妨碍）")

    @async_test
    async def test_pg_uncommitted_write_keeps_reuse_then_commit_copies(self):
        """未提交写入对快照不可见（照复用）；提交后下一单 COPY 变更表。"""
        await self._new_published_job()

        # 开一个事务插入但不提交，保持连接打开
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO publish_orders(order_id, order_no, channel, status)
                    SELECT COALESCE(MAX(order_id), 0) + 1, 'PO-UC-1', 'web', 'PUBLISHED'
                    FROM publish_orders
                    """
                )
            job2 = await self.mgr.create_job()
            await _wait_done(job2, 30)
            for name, t in job2.tables.items():
                self.assertEqual(t.action, "reused", f"{name} 应复用（未提交不妨碍）")
            await conn.commit()
        finally:
            await conn.close()

        job3 = await self.mgr.create_job()
        await _wait_done(job3, 30)
        self.assertEqual(job3.tables["orders"].action, "copied")
        self.assertEqual(job3.tables["details"].action, "reused")

    @async_test
    async def test_pg_commit_after_snapshot_still_reused(self):
        """取快照后、判定前提交的写入：本单不可见（照复用），下一单才 COPY。"""
        await self._new_published_job()

        async def write_after_snapshot(job):
            await self._business_write()  # 已提交，但在本单快照之后

        self.mgr.on_snapshot_acquired = write_after_snapshot
        try:
            job2 = await self.mgr.create_job()
            await _wait_done(job2, 30)
        finally:
            self.mgr.on_snapshot_acquired = None
        for name, t in job2.tables.items():
            self.assertEqual(t.action, "reused", f"{name} 应复用（快照后提交不可见）")

        job3 = await self.mgr.create_job()
        await _wait_done(job3, 30)
        for name, t in job3.tables.items():
            self.assertEqual(t.action, "copied", f"{name} 应实际 COPY（看到新写入）")

    @async_test
    async def test_pg_missing_source_zip_falls_back_to_copy(self):
        """找不到旧包：整单回退全量 COPY。"""
        job1 = await self._new_published_job()
        os.remove(job1.zip_path)

        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        for t in job2.tables.values():
            self.assertEqual(t.action, "copied")
            self.assertEqual(t.attempts, 1)
        self.assertIsNone(job2.reuse_source_job_id)

    @async_test
    async def test_pg_incomplete_source_csv_falls_back_per_table(self):
        """旧包某份 CSV 读不完整：该表回退 COPY，其余照复用。"""
        job1 = await self._new_published_job()

        # 篡改旧包：details.csv 被截断（与 manifest 记录不符），orders.csv 完好
        with zipfile.ZipFile(job1.zip_path) as zf:
            manifest_bytes = zf.read("manifest.json")
            orders_csv = zf.read("orders.csv")
        with zipfile.ZipFile(job1.zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("manifest.json", manifest_bytes)
            zf.writestr("orders.csv", orders_csv)
            zf.writestr("details.csv", b"detail_id,order_id\n1,1\n")

        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        self.assertEqual(job2.tables["orders"].action, "reused")
        self.assertEqual(job2.tables["details"].action, "copied")
        self.assertEqual(
            job2.tables["details"].rows_exported,
            await self._table_count("publish_order_details"),
        )

    @async_test
    async def test_pg_fail_tables_forced_to_copy(self):
        """建单指定模拟断线的表：照常 COPY（不参与复用），补读仍用原快照。"""
        await self._new_published_job()

        job2 = await self.mgr.create_job(fail_tables=["details"])
        await _wait_table(job2, "details", TableStatus.FAILED, 30)
        self.assertEqual(job2.tables["orders"].action, "reused")
        self.assertEqual(job2.tables["orders"].attempts, 0)
        self.assertEqual(job2.tables["details"].action, "copied")

        snapshot_before = job2.snapshot_id
        await self.mgr.retry_table(job2.job_id, "details")
        await _wait_done(job2, 30)
        self.assertEqual(job2.snapshot_id, snapshot_before)
        self.assertEqual(job2.tables["details"].attempts, 2)
        self.assertEqual(job2.tables["details"].action, "copied")

    @async_test
    async def test_pg_recreated_table_copied_and_tracking_reattached(self):
        """表被 DROP 重建：oid 变化兜底 COPY；事件触发器自动重挂，后续写入仍计数。"""
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                # 清空后重建 publish_orders（行数不变、不写数据 -> 计数不变，只有 oid 变）
                await cur.execute(
                    "TRUNCATE publish_order_details, publish_orders"
                )
                await cur.execute("DROP TABLE publish_orders CASCADE")
                await cur.execute(
                    """
                    CREATE TABLE publish_orders (
                        order_id    BIGINT PRIMARY KEY,
                        order_no    TEXT        NOT NULL UNIQUE,
                        channel     TEXT        NOT NULL,
                        status      TEXT        NOT NULL,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                    """
                )
                # 恢复 details 的外键（DROP CASCADE 会带走它；details 为空可直接校验）
                await cur.execute(
                    """
                    ALTER TABLE publish_order_details
                    ADD CONSTRAINT publish_order_details_order_id_fkey
                    FOREIGN KEY (order_id) REFERENCES publish_orders(order_id)
                    """
                )
            await conn.commit()
        finally:
            await conn.close()

        job1 = await self._new_published_job()  # 记录新 oid 的基线
        self.assertEqual(job1.tables["orders"].action, "copied")

        # 事件触发器应已自动重挂：插入一行 -> 下一单计数变多 -> COPY
        await self._write_orders_only(1)
        job2 = await self.mgr.create_job()
        await _wait_done(job2, 30)
        self.assertEqual(job2.tables["orders"].action, "copied")
        self.assertEqual(job2.tables["orders"].rows_exported, 1)
        self.assertEqual(job2.tables["details"].action, "reused")


async def _wait_table(job, name, status, timeout):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].status is status:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"table {name} -> {status} 超时：{job.tables[name].last_error}")


async def _wait_done(job, timeout):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
            if job.status is JobStatus.FAILED:
                raise AssertionError(f"job 失败：{job.fail_reason}")
            return
        await asyncio.sleep(0.1)
    raise AssertionError("job 完成超时")


def _count_data_rows(path: str) -> int:
    with open(path, "rb") as fp:
        return sum(1 for _ in fp) - 1  # 减 HEADER


if __name__ == "__main__":
    unittest.main(verbosity=2)
