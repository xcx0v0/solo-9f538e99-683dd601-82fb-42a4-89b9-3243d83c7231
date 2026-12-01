"""备份任务与表级状态模型（纯标准库，可离线测试）。

状态机：
  作业 job：RUNNING -> SUCCEEDED / FAILED
  表 table：PENDING -> EXPORTING -> DONE
                     \-> FAILED（断线）-> EXPORTING（补读）-> DONE
                                       \-> FAILED（窗口到期/快照失效，整单失败）

增量复用：每张表最终要么 action="copied"（从本单快照实际 COPY），
要么 action="reused"（本单快照看到的已提交写入计数与来源备份一致，
直接复用来源 ZIP 里的 CSV）。
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class JobStatus(str, Enum):
    RUNNING = "RUNNING"          # 还有表未导出，或处于补读窗口
    SUCCEEDED = "SUCCEEDED"      # 两张表 CSV 齐备
    FAILED = "FAILED"            # 窗口到期 / 快照失效 / 不可恢复错误


class TableStatus(str, Enum):
    PENDING = "PENDING"
    EXPORTING = "EXPORTING"
    DONE = "DONE"
    FAILED = "FAILED"


# 备份固定导出的两张表（逻辑名 -> 物理表名）
EXPORT_TABLES = {
    "orders": "publish_orders",
    "details": "publish_order_details",
}


@dataclass
class TableState:
    name: str                       # 逻辑名 orders / details
    table_name: str                 # 物理表名
    status: TableStatus = TableStatus.PENDING
    csv_path: Optional[str] = None  # 落盘成功后的最终 CSV 路径
    rows_exported: int = 0
    bytes_exported: int = 0
    attempts: int = 0               # 含首次导出在内的 COPY 尝试次数（复用的表恒为 0）
    last_error: Optional[str] = None
    # 最近一次断线时间；None 表示当前没有未恢复的断线
    failed_at: Optional[float] = None
    # ---- 增量复用判定结果 ----
    # "copied"=从本单快照实际 COPY；"reused"=复用来源 ZIP 的 CSV；None=尚未判定
    action: Optional[str] = None
    reuse_source_job_id: Optional[str] = None   # 复用来源作业 id（仅 reused 时有值）
    write_count_seen: Optional[int] = None      # 本单快照看到的该表已提交写入计数
    table_oid: Optional[int] = None             # 本单快照看到的 pg_class oid（表重建兜底）
    columns_seen: Optional[list[str]] = None    # 本单快照看到的列清单（DDL 兜底）
    csv_sha256: Optional[str] = None            # 最终 CSV 摘要，写入清单供下一单校验

    def mark_exporting(self) -> None:
        self.attempts += 1
        self.status = TableStatus.EXPORTING
        self.last_error = None

    def mark_done(self, csv_path: str, rows: int, size: int,
                  sha256: Optional[str] = None) -> None:
        self.status = TableStatus.DONE
        self.csv_path = csv_path
        self.rows_exported = rows
        self.bytes_exported = size
        self.csv_sha256 = sha256
        self.action = "copied"
        self.failed_at = None
        self.last_error = None

    def mark_reused(self, csv_path: str, rows: int, size: int,
                    source_job_id: str, sha256: Optional[str]) -> None:
        """复用来源 ZIP 的 CSV：直接 DONE，不发起 COPY（attempts 保持 0）。"""
        self.status = TableStatus.DONE
        self.csv_path = csv_path
        self.rows_exported = rows
        self.bytes_exported = size
        self.csv_sha256 = sha256
        self.action = "reused"
        self.reuse_source_job_id = source_job_id
        self.failed_at = None
        self.last_error = None

    def mark_failed(self, error: str, now: float) -> None:
        self.status = TableStatus.FAILED
        self.last_error = error
        self.failed_at = now

    def is_done(self) -> bool:
        return self.status is TableStatus.DONE


@dataclass
class BackupJob:
    job_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    status: JobStatus = JobStatus.RUNNING
    snapshot_id: Optional[str] = None
    snapshot_holder_pid: Optional[int] = None
    created_at: float = field(default_factory=time.monotonic)
    tables: dict[str, TableState] = field(default_factory=dict)
    zip_path: Optional[str] = None
    fail_reason: Optional[str] = None
    # 快照是否已确认失效（holder 连接断开 / PG 报错）
    snapshot_dead: bool = False
    # 本单实际使用的复用来源作业 id（来源 ZIP 不可读或没有来源时为 None）
    reuse_source_job_id: Optional[str] = None
    # 打包时生成的清单（同时写入 ZIP 内的 manifest.json）
    manifest: Optional[dict] = None

    @staticmethod
    def new() -> "BackupJob":
        job = BackupJob()
        job.tables = {
            logical: TableState(name=logical, table_name=physical)
            for logical, physical in EXPORT_TABLES.items()
        }
        return job

    def all_tables_done(self) -> bool:
        return all(t.is_done() for t in self.tables.values())

    def failed_tables(self) -> list[TableState]:
        return [t for t in self.tables.values() if t.status is TableStatus.FAILED]

    def fail(self, reason: str) -> None:
        self.status = JobStatus.FAILED
        self.fail_reason = reason

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "status": self.status.value,
            "snapshot_id": self.snapshot_id,
            "snapshot_holder_pid": self.snapshot_holder_pid,
            "snapshot_dead": self.snapshot_dead,
            "fail_reason": self.fail_reason,
            "zip_available": self.zip_path is not None,
            "reuse_source_job_id": self.reuse_source_job_id,
            "tables": {
                name: {
                    "table": t.table_name,
                    "status": t.status.value,
                    # "copied"=本单快照实际 COPY；"reused"=复用来源 ZIP；None=未判定
                    "action": t.action,
                    "reuse_source_job_id": t.reuse_source_job_id,
                    "write_count_seen": t.write_count_seen,
                    "csv_path": t.csv_path,
                    "rows_exported": t.rows_exported,
                    "bytes_exported": t.bytes_exported,
                    "attempts": t.attempts,
                    "last_error": t.last_error,
                    "failed_at_wall": t.failed_at,
                }
                for name, t in self.tables.items()
            },
        }
