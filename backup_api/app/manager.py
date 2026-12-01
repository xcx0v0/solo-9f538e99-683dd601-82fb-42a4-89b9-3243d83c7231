"""备份作业管理器（核心业务逻辑，仅依赖标准库）。

PostgreSQL 相关操作被抽象成 Backend 协议注入，因此本模块可以用内存假后端
在没有数据库/第三方库的环境下离线自测。

关键规则：
1. 建单即开启一个 REPEATABLE READ 事务拿到快照 id，事务连接在整单生命周期内
   持有快照；两张表用各自的连接 SET TRANSACTION SNAPSHOT 复用同一快照并行导出。
2. 单表断线后进入 FAILED，30 秒补读窗口内可单独重试该表；已 DONE 的表不重读，
   其 CSV 原样沿用。
3. 快照失效（holder 连接被终止等）或窗口到期仍未导齐 -> 整单 FAILED 并释放快照。
4. 两张表都 DONE 才生成 ZIP，否则下载接口拒绝。
5. 增量复用：建单拿到快照后，在同一快照事务内读元数据小表（各表已提交写入计数，
   不扫描业务表），与"本次服务运行内最新发布的 ZIP"里的 manifest.json 比对：
   计数变多（或表结构/表 oid 变化）-> 该表从本单快照实际 COPY；
   计数一致 -> 直接解出来源 ZIP 里的 CSV 复用（校验 sha256/行数/字节数，
   读不完整则该表回退 COPY）。找不到旧包 -> 整单全量 COPY。
6. 建单时指定模拟断线的表（fail_tables）不参与复用，照常 COPY，补读仍用原快照。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
import zipfile
from typing import Awaitable, Callable, Optional, Protocol

from .models import BackupJob, JobStatus, TableState, TableStatus

logger = logging.getLogger("backup.manager")

# ZIP 内清单文件名：记录每表 复用/实际COPY、行数、摘要、写入计数等，
# 既给 /docs 作业详情看，也作为下一单复用判定的来源数据
MANIFEST_NAME = "manifest.json"


class TableExportError(Exception):
    """导出过程中连接断开等可重试错误。"""


class SnapshotInvalidError(Exception):
    """原快照已失效，重试无意义，整单失败。"""


class ExportResult:
    def __init__(self, rows: int, size_bytes: int):
        self.rows = rows
        self.size_bytes = size_bytes


class Backend(Protocol):
    """由 PostgreSQL 适配层实现；测试时用假实现替换。"""

    async def acquire_snapshot(self) -> tuple[str, int]:
        """开启持有快照的事务，返回 (snapshot_id, holder 后端进程 pid)。"""

    async def release_snapshot(self, snapshot_id: str) -> None:
        """提交/回滚 holder 事务，释放快照。"""

    async def snapshot_alive(self, job: BackupJob) -> bool:
        """holder 事务与快照是否仍然有效。"""

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted: Callable[[], bool],
    ) -> ExportResult:
        """用独立连接复用 job 的快照导出单表到 CSV。

        is_interrupted 返回 True 时，应在写完部分数据后抛出 TableExportError，
        用于模拟读表断线。断线产生的 .partial 文件由管理器清理。
        """

    async def read_write_counters(
        self, job: BackupJob, table_names: list[str]
    ) -> dict[str, int]:
        """在 job 快照所属事务内读各表已提交写入计数（物理表名 -> 次数）。

        只读元数据小表，不扫描业务表；未提交/已回滚的写入不计入。
        """

    async def read_table_schema(self, job: BackupJob, table_name: str) -> dict:
        """同一快照事务内读表结构信息：{"oid", "columns", "tracking"}。

        oid 用于识别表被 DROP/重建；columns 用于识别列级 DDL；
        tracking 表示该表的写入计数触发器仍在（被重建且未重挂时不得复用）。
        """


class _PublishedZip:
    """本次服务运行内最新发布（可下载）的 ZIP，作为下一单的复用来源。

    只存在于进程内存：服务重启后不跨运行复用，首单自然全量 COPY。
    """

    __slots__ = ("job_id", "zip_path")

    def __init__(self, job_id: str, zip_path: str) -> None:
        self.job_id = job_id
        self.zip_path = zip_path


class BackupManager:
    def __init__(
        self,
        backend: Backend,
        backup_dir: str,
        retry_window_seconds: float = 30.0,
        sweep_interval: float = 1.0,
    ) -> None:
        self.backend = backend
        self.backup_dir = backup_dir
        self.retry_window = retry_window_seconds
        self.sweep_interval = sweep_interval
        self._jobs: dict[str, BackupJob] = {}
        # 每张表一把"尝试锁"：同一表的导出/补读互斥，不同表互不阻塞 -> 两表并行
        self._table_locks: dict[str, dict[str, asyncio.Lock]] = {}
        # 作业级状态锁：保护状态机迁移
        self._state_locks: dict[str, asyncio.Lock] = {}
        # 每张表挂起的断线模拟标记：job_id -> {table_name, ...}
        self._pending_faults: dict[str, set[str]] = {}
        # 本次服务运行内最新发布的 ZIP（复用来源；重启后为空，首单全量 COPY）
        self._latest_published: Optional[_PublishedZip] = None
        # 测试钩子：快照刚拿到、复用判定之前调用，用于"取快照后提交写入"场景
        self.on_snapshot_acquired: Optional[Callable[[BackupJob], Awaitable[None]]] = None
        self._sweeper_task: Optional[asyncio.Task] = None
        os.makedirs(self.backup_dir, exist_ok=True)

    # ---------------- 生命周期 ----------------

    async def start(self) -> None:
        if self._sweeper_task is None:
            self._sweeper_task = asyncio.create_task(self._sweep_expired())

    async def stop(self) -> None:
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            self._sweeper_task = None
        # 关闭时释放所有仍持有的快照
        for job in list(self._jobs.values()):
            if job.status is JobStatus.RUNNING and job.snapshot_id:
                await self._safe_release(job)

    # ---------------- 查询 ----------------

    def get_job(self, job_id: str) -> BackupJob:
        if job_id not in self._jobs:
            raise KeyError(job_id)
        return self._jobs[job_id]

    def list_jobs(self) -> list[BackupJob]:
        return list(self._jobs.values())

    def seconds_left_in_window(self, job: BackupJob, table: TableState) -> Optional[float]:
        if table.failed_at is None:
            return None
        return max(0.0, self.retry_window - (time.monotonic() - table.failed_at))

    # ---------------- 建单 / 导出 ----------------

    async def create_job(self, fail_tables: Optional[list[str]] = None) -> BackupJob:
        job = BackupJob.new()
        self._jobs[job.job_id] = job
        self._state_locks[job.job_id] = asyncio.Lock()
        self._table_locks[job.job_id] = {name: asyncio.Lock() for name in job.tables}
        if fail_tables:
            unknown = set(fail_tables) - set(job.tables)
            if unknown:
                raise ValueError(f"unknown table(s): {sorted(unknown)}")
            self._pending_faults[job.job_id] = set(fail_tables)

        job_dir = os.path.join(self.backup_dir, job.job_id)
        os.makedirs(job_dir, exist_ok=True)

        # 1) 先拿到全单统一快照
        try:
            snapshot_id, holder_pid = await self.backend.acquire_snapshot()
        except Exception as exc:
            job.fail(f"acquire snapshot failed: {exc}")
            raise
        job.snapshot_id = snapshot_id
        job.snapshot_holder_pid = holder_pid
        logger.info("job %s acquired snapshot %s (pid=%s)", job.job_id, snapshot_id, holder_pid)

        # 测试钩子：快照刚拿到、复用判定之前的精确时点（"取快照后提交写入"场景）
        if self.on_snapshot_acquired is not None:
            try:
                await self.on_snapshot_acquired(job)
            except Exception:
                logger.exception("on_snapshot_acquired hook failed")

        # 2) 增量复用判定：只读元数据小表与系统目录（同一快照事务），不扫描业务表。
        #    判定异常不致命：回退为全量 COPY，语义与旧版本一致。
        try:
            await self._apply_reuse(job, set(fail_tables or ()))
        except Exception:
            logger.exception("job %s 复用判定异常，整单回退为全量 COPY", job.job_id)
            for t in job.tables.values():
                if t.action is None:
                    t.action = "copied"

        # 3) 仍需 COPY 的表各自起任务，从同一快照并行导出；已复用的表不再触碰
        for logical_name, table in job.tables.items():
            if not table.is_done():
                asyncio.create_task(self._run_export(job.job_id, logical_name))

        # 4) 全部表都复用时没有导出任务，直接收尾（释放快照、打包、登记发布）
        async with self._state_locks[job.job_id]:
            if job.status is JobStatus.RUNNING and job.all_tables_done():
                await self._complete_job(job)
        return job

    # ---------------- 增量复用 ----------------

    async def _apply_reuse(self, job: BackupJob, forced_copy: set[str]) -> None:
        """在同一快照事务内做复用判定，并把可复用表的 CSV 从来源 ZIP 解出来。

        判定只读元数据小表（已提交写入计数）与系统目录（oid/列清单/触发器），
        不扫描业务表。任何一步不满足，该表保持 action="copied" 走正常 COPY。
        """
        physical_names = [t.table_name for t in job.tables.values()]
        counts = await self.backend.read_write_counters(job, physical_names)
        schemas = {
            t.table_name: await self.backend.read_table_schema(job, t.table_name)
            for t in job.tables.values()
        }
        for t in job.tables.values():
            t.write_count_seen = counts.get(t.table_name, 0)
            meta = schemas.get(t.table_name) or {}
            t.table_oid = meta.get("oid")
            t.columns_seen = meta.get("columns")
            t.action = "copied"  # 默认实际 COPY；下面满足条件才改复用

        # 复用来源：本次服务运行中、建单时刻最新发布的 ZIP
        source = self._latest_published
        manifest = self._read_source_manifest(source) if source else None
        if source is None or manifest is None:
            if source is not None:
                logger.warning(
                    "job %s 来源 ZIP 找不到或读不出（%s），整单回退全量 COPY",
                    job.job_id, source.zip_path,
                )
            return
        job.reuse_source_job_id = source.job_id
        src_tables = manifest.get("tables") or {}

        for name, table in job.tables.items():
            if name in forced_copy:
                continue  # 建单时指定模拟断线的表：照常 COPY，不参与复用
            entry = src_tables.get(name)
            if not isinstance(entry, dict):
                continue
            meta = schemas[table.table_name]
            if not meta.get("tracking"):
                continue  # 计数触发器不在（表被重建过等），计数不可信 -> COPY
            if table.write_count_seen is None or \
                    entry.get("write_count") != table.write_count_seen:
                continue  # 本单快照多看到已提交写入（或计数异常回退）-> COPY
            if table.table_oid is None or entry.get("table_oid") != table.table_oid:
                continue  # 表被 DROP/重建（oid 变化）-> COPY
            if not table.columns_seen or entry.get("columns") != table.columns_seen:
                continue  # 列结构变化（DDL 不计写入计数，这里兜底）-> COPY
            # 从来源 ZIP 解出该表 CSV 并校验完整性；读不完整则照常 COPY
            self._materialize_reused_csv(job, table, source, entry)

    @staticmethod
    def _read_source_manifest(source: Optional[_PublishedZip]) -> Optional[dict]:
        """从来源 ZIP 读 manifest.json；找不到旧包或读不出来都返回 None。"""
        if source is None or not os.path.exists(source.zip_path):
            return None
        try:
            with zipfile.ZipFile(source.zip_path) as zf:
                with zf.open(MANIFEST_NAME) as fp:
                    manifest = json.loads(fp.read().decode("utf-8"))
            return manifest if isinstance(manifest, dict) else None
        except Exception:
            logger.exception("读取来源 ZIP %s 的 %s 失败", source.zip_path, MANIFEST_NAME)
            return None

    def _materialize_reused_csv(
        self, job: BackupJob, table: TableState, source: _PublishedZip, entry: dict
    ) -> bool:
        """把来源 ZIP 里该表的 CSV 解到本单目录并校验；失败返回 False（照常 COPY）。"""
        arcname = entry.get("csv") or f"{table.name}.csv"
        final_path, _ = self._csv_paths(job, table)
        tmp_path = final_path + ".reusing"
        try:
            digest = hashlib.sha256()
            size = 0
            newlines = 0
            # zipfile 读取时自动校验 CRC32，截断/损坏会抛 BadZipFile
            with zipfile.ZipFile(source.zip_path) as zf:
                with zf.open(arcname) as src, open(tmp_path, "wb") as dst:
                    for chunk in iter(lambda: src.read(1 << 20), b""):
                        dst.write(chunk)
                        digest.update(chunk)
                        size += len(chunk)
                        newlines += chunk.count(b"\n")
            rows = max(0, newlines - 1)  # HEADER 占一行
            sha256 = digest.hexdigest()
            # 完整性校验：行数/字节数/摘要任一不符都视为"读不完整"
            if entry.get("rows") is not None and entry["rows"] != rows:
                raise ValueError(f"行数不符 manifest={entry['rows']} actual={rows}")
            if entry.get("bytes") is not None and entry["bytes"] != size:
                raise ValueError(f"字节数不符 manifest={entry['bytes']} actual={size}")
            if entry.get("sha256") and entry["sha256"] != sha256:
                raise ValueError("sha256 不符")
            os.replace(tmp_path, final_path)
        except Exception as exc:
            self._remove_quietly(tmp_path)
            logger.warning(
                "job %s 复用 %s 失败（%s），该表照常从本单快照 COPY",
                job.job_id, arcname, exc,
            )
            return False
        table.mark_reused(final_path, rows, size, source.job_id, sha256)
        logger.info(
            "job %s 表 %s 复用 job %s 的 CSV（%s 行，已提交写入计数未变）",
            job.job_id, table.name, source.job_id, rows,
        )
        return True

    def _csv_paths(self, job: BackupJob, table: TableState) -> tuple[str, str]:
        job_dir = os.path.join(self.backup_dir, job.job_id)
        final_path = os.path.join(job_dir, f"{table.name}.csv")
        partial_path = final_path + ".partial"
        return final_path, partial_path

    async def _run_export(self, job_id: str, table_name: str) -> None:
        job = self._jobs[job_id]
        table = job.tables[table_name]
        final_path, partial_path = self._csv_paths(job, table)

        # 每表独立尝试锁：同表导出/补读互斥，两张表之间完全并行
        async with self._table_locks[job_id][table_name]:
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    return
                if table.is_done():
                    # 已导好的表永不重读
                    return
                if not await self._snapshot_usable(job):
                    await self._fail_job(job, "snapshot invalid before export")
                    return
                table.mark_exporting()

            # 每次检查都实时读取挂起标记，使"导出进行中挂断线"也能生效
            def is_interrupted() -> bool:
                return table_name in self._pending_faults.get(job_id, set())

            try:
                result = await self.backend.export_table(
                    job, table, partial_path, is_interrupted
                )
            except SnapshotInvalidError as exc:
                self._consume_fault(job_id, table_name)
                async with self._state_locks[job_id]:
                    job.snapshot_dead = True
                    table.mark_failed(str(exc), time.monotonic())
                    await self._fail_job(job, f"snapshot invalid: {exc}")
                return
            except TableExportError as exc:
                self._consume_fault(job_id, table_name)
                # 清掉断线产生的残文件；下次补读从头 COPY，但仍走原快照
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(str(exc), time.monotonic())
                    await self._check_window(job)
                logger.warning(
                    "job %s table %s interrupted: %s；进入 %.0f 秒补读窗口",
                    job_id, table_name, exc, self.retry_window,
                )
                return
            except Exception as exc:  # 未预期错误同样按断线处理，留给补读一次机会
                self._consume_fault(job_id, table_name)
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(f"unexpected: {exc!r}", time.monotonic())
                    await self._check_window(job)
                logger.exception("job %s table %s unexpected error", job_id, table_name)
                return

            # 成功：partial 原子改名，已 DONE 的其他表完全不受影响
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    self._remove_quietly(partial_path)
                    return
                os.replace(partial_path, final_path)
                digest = self._sha256_path(final_path)
                table.mark_done(final_path, result.rows, result.size_bytes, sha256=digest)
                logger.info(
                    "job %s table %s DONE rows=%s", job_id, table_name, result.rows
                )
                if job.all_tables_done():
                    await self._complete_job(job)

    def _consume_fault(self, job_id: str, table_name: str) -> None:
        faults = self._pending_faults.get(job_id)
        if faults:
            faults.discard(table_name)

    # ---------------- 断线补读 ----------------

    async def retry_table(self, job_id: str, table_name: str, fail_again: bool = False) -> BackupJob:
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        table = job.tables[table_name]

        async with self._state_locks[job_id]:
            # 幂等：已导好的表永不重读，作业结束后也允许安全调用
            if table.is_done():
                return job
            if table.status is not TableStatus.FAILED:
                raise RuntimeError(f"table {table_name} 当前状态 {table.status.value}，无需重试")

            # 补读窗口优先判断：窗口到期是该表不可补读的确定性原因
            left = self.seconds_left_in_window(job, table)
            if left is None or left <= 0:
                await self._fail_job(job, f"表 {table_name} 补读窗口（{self.retry_window:.0f}s）已到期")
                raise TimeoutError("补读窗口已到期，整单失败")

            if job.snapshot_dead or not await self._snapshot_usable(job):
                job.snapshot_dead = True
                await self._fail_job(job, "原快照已失效，补读被拒绝")
                raise SnapshotInvalidError("原快照已失效，整单失败")

            if job.status is not JobStatus.RUNNING:
                raise SnapshotInvalidError(f"job {job_id} 已结束（{job.status.value}），无法补读")

            if fail_again:
                self._pending_faults.setdefault(job_id, set()).add(table_name)

        logger.info("job %s retry table %s，窗口剩余 %.1fs", job_id, table_name, left)
        asyncio.create_task(self._run_export(job_id, table_name))
        return job

    def arm_disconnect(self, job_id: str, table_name: str) -> None:
        """模拟读表断线：给指定表的下一次导出尝试挂上中断标记。

        表正在 EXPORTING 也能挂：后端在批次间隙检查标记并主动断开。
        """
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        if job.status is not JobStatus.RUNNING:
            raise RuntimeError(f"job {job_id} 已结束")
        self._pending_faults.setdefault(job_id, set()).add(table_name)

    async def kill_snapshot(self, job_id: str) -> BackupJob:
        """模拟快照失效：终止 holder 后端进程（由后端实现终止动作）。"""
        job = self.get_job(job_id)
        if job.status is not JobStatus.RUNNING:
            return job
        # 优先走后端的"硬终止"（PG: pg_terminate_backend），假后端可退化为 release
        terminate = getattr(self.backend, "terminate_holder", None)
        if terminate is not None:
            await terminate(job)
        else:
            await self.backend.release_snapshot(job.snapshot_id or "")
        job.snapshot_dead = True
        # 正在跑的导出依赖该快照，下一次后端交互会报错；这里同时把未完成表标记掉
        async with self._state_locks[job_id]:
            for table in job.tables.values():
                if not table.is_done() and table.status is not TableStatus.FAILED:
                    table.mark_failed("snapshot holder terminated", time.monotonic())
            await self._fail_job(job, "快照 holder 连接被终止，快照失效")
        return job

    # ---------------- 窗口巡检 / 收尾 ----------------

    async def _sweep_expired(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.sweep_interval)
                for job in list(self._jobs.values()):
                    if job.status is JobStatus.RUNNING:
                        await self._check_window(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("sweep error")

    async def _check_window(self, job: BackupJob) -> None:
        if job.status is not JobStatus.RUNNING:
            return
        for table in job.failed_tables():
            left = self.seconds_left_in_window(job, table)
            if left is not None and left <= 0:
                await self._fail_job(
                    job,
                    f"表 {table.name} 断线后 {self.retry_window:.0f}s 补读窗口到期仍未导齐",
                )
                return

    async def _snapshot_usable(self, job: BackupJob) -> bool:
        if job.snapshot_dead or not job.snapshot_id:
            return False
        try:
            return await self.backend.snapshot_alive(job)
        except Exception:
            logger.exception("snapshot_alive check failed")
            return False

    async def _complete_job(self, job: BackupJob) -> None:
        if not job.all_tables_done():
            return
        job.status = JobStatus.SUCCEEDED
        # 数据已全部落盘，快照不再需要
        await self._safe_release(job)
        # 两份 CSV 齐备 -> 打包 ZIP，开放下载
        zip_path = self.build_zip_when_ready(job)
        if zip_path:
            # 登记为本次服务运行内最新发布的 ZIP，作为下一单的复用来源
            self._latest_published = _PublishedZip(job.job_id, zip_path)
        logger.info("job %s 全部表导出完成，快照已释放，ZIP 已打包", job.job_id)

    async def _fail_job(self, job: BackupJob, reason: str) -> None:
        if job.status is JobStatus.FAILED:
            return
        job.fail(reason)
        await self._safe_release(job)
        logger.error("job %s FAILED: %s", job.job_id, reason)

    async def _safe_release(self, job: BackupJob) -> None:
        if not job.snapshot_id:
            return
        try:
            await self.backend.release_snapshot(job.snapshot_id)
        except Exception:
            logger.exception("release snapshot failed for job %s", job.job_id)

    @staticmethod
    def _remove_quietly(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    # ---------------- ZIP 门禁 ----------------

    def zip_path_if_ready(self, job_id: str) -> str:
        job = self.get_job(job_id)
        if not job.all_tables_done():
            raise RuntimeError("两份 CSV 未齐备，ZIP 暂不开放下载")
        if job.zip_path is None:
            raise RuntimeError("ZIP 尚未打包")
        if not os.path.exists(job.zip_path):
            raise RuntimeError("ZIP 文件丢失")
        return job.zip_path

    def build_zip_when_ready(self, job: BackupJob) -> Optional[str]:
        """两张表都 DONE 后打包（CSV + manifest.json）；否则返回 None。"""
        if not job.all_tables_done():
            return None
        job_dir = os.path.join(self.backup_dir, job.job_id)
        manifest = self._build_manifest(job)
        manifest_path = os.path.join(job_dir, MANIFEST_NAME)
        with open(manifest_path, "w", encoding="utf-8") as fp:
            json.dump(manifest, fp, ensure_ascii=False, indent=2)

        zip_path = os.path.join(job_dir, f"backup_{job.job_id}.zip")
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for table in job.tables.values():
                assert table.csv_path and os.path.exists(table.csv_path)
                zf.write(table.csv_path, arcname=os.path.basename(table.csv_path))
            zf.write(manifest_path, arcname=MANIFEST_NAME)
        job.zip_path = zip_path
        job.manifest = manifest
        return zip_path

    @staticmethod
    def _build_manifest(job: BackupJob) -> dict:
        """清单：既写入 ZIP 供下载方查看，也是下一单复用判定的来源数据。"""
        return {
            "format": 1,
            "job_id": job.job_id,
            "created_at_unix": time.time(),
            "snapshot_id": job.snapshot_id,
            "reuse_source_job_id": job.reuse_source_job_id,
            "tables": {
                name: {
                    "table_name": t.table_name,
                    "action": t.action,  # copied=实际 COPY / reused=复用来源 ZIP
                    "csv": f"{name}.csv",
                    "rows": t.rows_exported,
                    "bytes": t.bytes_exported,
                    "sha256": t.csv_sha256,
                    "write_count": t.write_count_seen,
                    "table_oid": t.table_oid,
                    "columns": t.columns_seen,
                    "source_job_id": t.reuse_source_job_id,
                }
                for name, t in job.tables.items()
            },
        }

    @staticmethod
    def _sha256_path(path: str) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as fp:
            for chunk in iter(lambda: fp.read(1 << 20), b""):
                digest.update(chunk)
        return digest.hexdigest()
