"""离线自测：内存假后端，模拟 PG 快照/COPY/断线/写入计数语义，仅依赖标准库。"""
from __future__ import annotations

import asyncio
import time

from app.manager import (
    ExportResult,
    SnapshotInvalidError,
    TableExportError,
)
from app.models import BackupJob, TableState

# 物理表名 -> (oid, 列清单)，模拟系统目录
_FAKE_SCHEMA = {
    "publish_orders": {
        "oid": 50001,
        "columns": ["order_id", "order_no", "channel", "status", "created_at"],
    },
    "publish_order_details": {
        "oid": 50002,
        "columns": ["detail_id", "order_id", "sku", "quantity", "unit_price", "created_at"],
    },
}


class FakeBackend:
    """行为契约与 PgBackend 对齐：

    - acquire_snapshot 返回快照 id 并登记 holder；
    - export_table 分批写 .partial CSV，支持 is_interrupted 中断（抛 TableExportError）；
    - holder 被 terminate 后，任何复用该快照的导出抛 SnapshotInvalidError；
    - 记录每个快照看到的"数据版本"，用于断言并行导出读到同一版本；
    - write_counters 模拟 backup_ctl.table_write_counters：只计已提交写入，
      快照冻结计数版本；read_write_counters 在"快照事务内"读冻结版本。
    """

    def __init__(
        self,
        table_rows: dict[str, int] | None = None,
        chunk_delay: float = 0.01,
        chunks: int = 10,
    ) -> None:
        # 逻辑表名 -> 当前已提交数据行数（业务写入会增长）
        self.table_rows = table_rows or {"orders": 2000, "details": 200_000}
        # 物理表名 -> 已提交写入计数（模拟语句级触发器维护的元数据小表）
        self.write_counters = {name: 0 for name in _FAKE_SCHEMA}
        self.chunk_delay = chunk_delay
        self.chunks = chunks
        self._holders: dict[str, dict] = {}
        self._next_snapshot = 0
        # 未提交事务暂存（begin_write/stage_write/commit_write/rollback_write）
        self._pending_txn: dict[str, int] | None = None
        # 与 PgBackend 对齐：跟踪是否就绪（False 时 read_write_counters 报错）
        self.tracking_ready = True
        # 每次导出尝试看到的快照版本，供测试断言
        self.export_attempts: list[tuple[str, str, int]] = []
        # (snapshot_id, table_name) 被导出的次数
        self.export_counts: dict[tuple[str, str], int] = {}
        # 每次导出尝试的 (表名, 开始时间, 结束时间)，用于断言两表并行重叠
        self.export_windows: list[tuple[str, float, float]] = []

    async def acquire_snapshot(self) -> tuple[str, int]:
        self._next_snapshot += 1
        snap = f"0000000A-000000{self._next_snapshot:02X}-0"
        # 快照固化当前已提交的行数版本与写入计数版本
        self._holders[snap] = {
            "pid": 10000 + self._next_snapshot,
            "version": dict(self.table_rows),
            "counters": dict(self.write_counters),
            "alive": True,
        }
        await asyncio.sleep(0)
        return snap, self._holders[snap]["pid"]

    async def release_snapshot(self, snapshot_id: str) -> None:
        self._holders.pop(snapshot_id, None)

    async def snapshot_alive(self, job: BackupJob) -> bool:
        holder = self._holders.get(job.snapshot_id or "")
        return bool(holder and holder["alive"])

    async def terminate_holder(self, job: BackupJob) -> None:
        holder = self._holders.get(job.snapshot_id or "")
        if holder:
            holder["alive"] = False
        self._holders.pop(job.snapshot_id or "", None)

    # ---------------- 业务写入（含未提交/回滚建模） ----------------

    def business_write(self, orders: int = 0, details: int = 0) -> None:
        """模拟业务持续写入并立即提交（只影响新版本，快照版本不变）。"""
        self.table_rows["orders"] += orders
        self.table_rows["details"] += details
        # 语句级触发器语义：每张被写到的表计数 +1（已提交才计入）
        if orders:
            self.write_counters["publish_orders"] += 1
        if details:
            self.write_counters["publish_order_details"] += 1

    def begin_write(self) -> None:
        """开启一个未提交的业务事务；之后的 stage_write 对快照与计数均不可见。"""
        assert self._pending_txn is None
        self._pending_txn = {"orders": 0, "details": 0}

    def stage_write(self, orders: int = 0, details: int = 0) -> None:
        assert self._pending_txn is not None
        self._pending_txn["orders"] += orders
        self._pending_txn["details"] += details

    def commit_write(self) -> None:
        """提交：行数与写入计数同时生效（原子，模拟真实事务）。"""
        assert self._pending_txn is not None
        self.business_write(
            orders=self._pending_txn["orders"], details=self._pending_txn["details"]
        )
        self._pending_txn = None

    def rollback_write(self) -> None:
        """回滚：行数与写入计数都不变 —— 已回滚的写入不妨碍复用。"""
        assert self._pending_txn is not None
        self._pending_txn = None

    # ---------------- 复用判定（快照事务内读元数据） ----------------

    def _holder_or_raise(self, job: BackupJob) -> dict:
        holder = self._holders.get(job.snapshot_id or "")
        if not holder or not holder["alive"]:
            raise SnapshotInvalidError(f"快照 {job.snapshot_id} 已失效")
        return holder

    async def read_write_counters(
        self, job: BackupJob, table_names: list[str]
    ) -> dict[str, int]:
        if not self.tracking_ready:
            raise RuntimeError("写入计数跟踪未就绪")
        holder = self._holder_or_raise(job)
        return {name: holder["counters"].get(name, 0) for name in table_names}

    async def read_table_schema(self, job: BackupJob, table_name: str) -> dict:
        self._holder_or_raise(job)
        meta = _FAKE_SCHEMA[table_name]
        return {"oid": meta["oid"], "columns": list(meta["columns"]), "tracking": True}

    # ---------------- 导出 ----------------

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted,
    ) -> ExportResult:
        holder = self._holders.get(job.snapshot_id or "")
        if not holder or not holder["alive"]:
            raise SnapshotInvalidError(f"快照 {job.snapshot_id} 已失效")

        key = (job.snapshot_id, table.name)
        self.export_counts[key] = self.export_counts.get(key, 0) + 1
        attempt = self.export_counts[key]
        # 固化快照版本里的行数
        total_rows = holder["version"][table.name]
        self.export_attempts.append((job.snapshot_id, table.name, attempt))

        per_chunk = max(1, total_rows // self.chunks)
        written_rows = 0
        size = 0
        started = time.monotonic()
        try:
            with open(dest_csv_path, "wb") as fp:
                header = b"id,data\n"
                fp.write(header)
                size += len(header)
                while written_rows < total_rows:
                    await asyncio.sleep(self.chunk_delay)
                    if not holder["alive"]:
                        raise SnapshotInvalidError("导出途中 holder 被终止")
                    n = min(per_chunk, total_rows - written_rows)
                    block = "".join(f"{written_rows + i},v\n" for i in range(n)).encode()
                    fp.write(block)
                    fp.flush()
                    size += len(block)
                    written_rows += n
                    if is_interrupted():
                        raise TableExportError(
                            f"模拟断线：{table.table_name} 导到 {written_rows}/{total_rows} 行断开"
                        )
        finally:
            self.export_windows.append((table.name, started, time.monotonic()))
        return ExportResult(rows=total_rows, size_bytes=size)
