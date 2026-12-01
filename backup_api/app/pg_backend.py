"""PostgreSQL 适配层：快照事务 + 同快照并行 COPY 导出 CSV。

psycopg 3 (async)。连接拓扑：
  - 每个作业一条 holder 连接：BEGIN ISOLATION LEVEL REPEATABLE READ，
    SELECT pg_export_snapshot() 拿快照 id，事务在整单生命周期内保持打开，
    快照不被 vacuum 回收，其他连接可用 SET TRANSACTION SNAPSHOT 复用。
  - 每张表的每次导出尝试一条独立连接：同样开 REPEATABLE READ 事务，
    SET TRANSACTION SNAPSHOT '<id>' 后 COPY ... TO STDOUT (FORMAT CSV, HEADER)。
    两条导出连接互不阻塞 -> 并行；业务写入照常，快照保证读到的是建单瞬间的版本。

增量复用的变更判定（不扫描业务表）：
  - backup_ctl.table_write_counters 记录每张业务表"已提交"的 DML 语句数，
    由语句级触发器在与业务写入同一个事务里 +1 —— 未提交/已回滚的写入不计入；
  - 建单后在 holder 快照事务内读这张小表，与来源 ZIP 清单里的计数比对，
    判定与数据导出处于同一快照，结果一致。
"""
from __future__ import annotations

import logging
from typing import Callable, Iterable

import psycopg
from psycopg import sql

from .manager import (
    ExportResult,
    SnapshotInvalidError,
    TableExportError,
)
from .models import BackupJob, TableState

logger = logging.getLogger("backup.pg")

# SET TRANSACTION SNAPSHOT 失败通常意味着快照事务已结束 -> 快照失效
_SNAPSHOT_DEAD_SQLSTATES = {"0A000", "2F003", "3D000", "55P03", "08000", "08003", "08006"}

# 写入计数元数据（幂等）。逐条单独执行：psycopg3 的 execute 一次只跑一条语句。
# 触发器与业务写入同事务提交/回滚，因此计数只反映"已提交"的写入。
_TRACKING_CORE_DDL = [
    "CREATE SCHEMA IF NOT EXISTS backup_ctl",
    """
    CREATE TABLE IF NOT EXISTS backup_ctl.table_write_counters (
        table_name  text PRIMARY KEY,
        write_count bigint NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS backup_ctl.tracked_tables (
        table_name text PRIMARY KEY
    )
    """,
    """
    CREATE OR REPLACE FUNCTION backup_ctl.track_table_write() RETURNS trigger
    LANGUAGE plpgsql AS $func$
    BEGIN
        INSERT INTO backup_ctl.table_write_counters(table_name, write_count)
        VALUES (TG_TABLE_NAME, 1)
        ON CONFLICT (table_name)
        DO UPDATE SET write_count = table_write_counters.write_count + 1;
        RETURN NULL;
    END;
    $func$
    """,
    # 为 tracked_tables 里登记、且当前缺少计数触发器的表补挂触发器（幂等）
    """
    CREATE OR REPLACE FUNCTION backup_ctl.ensure_triggers() RETURNS void
    LANGUAGE plpgsql AS $func$
    DECLARE
        t text;
    BEGIN
        FOR t IN SELECT table_name FROM backup_ctl.tracked_tables LOOP
            IF to_regclass('public.' || t) IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM pg_trigger
                WHERE tgname = 'backup_ctl_track_write'
                  AND tgrelid = ('public.' || t)::regclass
            ) THEN
                EXECUTE format(
                    'CREATE TRIGGER backup_ctl_track_write
                     AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON public.%I
                     FOR EACH STATEMENT EXECUTE FUNCTION backup_ctl.track_table_write()',
                    t);
            END IF;
        END LOOP;
    END;
    $func$
    """,
    """
    CREATE OR REPLACE FUNCTION backup_ctl.reattach_after_ddl() RETURNS event_trigger
    LANGUAGE plpgsql AS $func$
    BEGIN
        PERFORM backup_ctl.ensure_triggers();
    END;
    $func$
    """,
]

# 表被 DROP/重建后自动重挂计数触发器（建事件触发器需要超级用户，失败仅告警）
_TRACKING_EVENT_TRIGGER_DDL = [
    "DROP EVENT TRIGGER IF EXISTS backup_ctl_reattach",
    """
    CREATE EVENT TRIGGER backup_ctl_reattach ON ddl_command_end
    WHEN TAG IN ('CREATE TABLE', 'CREATE TABLE AS', 'SELECT INTO', 'ALTER TABLE')
    EXECUTE FUNCTION backup_ctl.reattach_after_ddl()
    """,
]


class PgBackend:
    def __init__(self, dsn: str, copy_itersize: int = 2000) -> None:
        self.dsn = dsn
        self.copy_itersize = copy_itersize
        # snapshot_id -> 持有快照的连接
        self._holders: dict[str, psycopg.AsyncConnection] = {}
        # 写入计数元数据是否就绪；未就绪时复用判定失败 -> 全部表实际 COPY
        self.tracking_ready = False

    async def _connect(self) -> psycopg.AsyncConnection:
        # 业务库可能有空闲连接限制；保持小参数、显式 TCP keepalive
        return await psycopg.AsyncConnection.connect(
            self.dsn,
            connect_timeout=5,
            tcp_keepalives_idle=10,
            tcp_keepalives_interval=5,
            tcp_keepalives_count=3,
            autocommit=False,
        )

    # ---------------- 快照 ----------------

    async def acquire_snapshot(self) -> tuple[str, int]:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                await cur.execute("SELECT pg_export_snapshot(), pg_backend_pid()")
                snapshot_id, pid = await cur.fetchone()  # type: ignore[misc]
            self._holders[snapshot_id] = conn
            return snapshot_id, int(pid)
        except Exception:
            try:
                await conn.close()
            except Exception:
                pass
            raise

    async def release_snapshot(self, snapshot_id: str) -> None:
        """结束 holder 事务并归还连接，快照随之可被回收。幂等。"""
        conn = self._holders.pop(snapshot_id, None)
        if conn is None:
            return
        try:
            if not conn.closed:
                async with conn.cursor() as cur:
                    # 只读事务，ROLLBACK/COMMIT 都会结束事务并释放快照
                    await cur.execute("ROLLBACK")
        except Exception:
            logger.debug("rollback holder failed", exc_info=True)
        finally:
            try:
                await conn.close()
            except Exception:
                pass

    async def snapshot_alive(self, job: BackupJob) -> bool:
        if not job.snapshot_id:
            return False
        conn = self._holders.get(job.snapshot_id)
        if conn is None or conn.closed:
            return False
        try:
            async with conn.cursor() as cur:
                # holder 事务内查询：事务已中断/连接已断时会抛错
                await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    # ---------------- 写入计数（增量复用判定） ----------------

    async def ensure_tracking(self, table_names: Iterable[str]) -> None:
        """安装写入计数元数据并给业务表挂触发器（幂等，可重复调用）。

        完全非致命：核心元数据装不上 -> tracking_ready=False，复用判定整体
        回退为全量 COPY；事件触发器（DDL 后自动重挂）装不上只告警，
        不影响已挂表的正确性。
        """
        table_names = list(table_names)
        try:
            conn = await self._connect()
            try:
                async with conn.cursor() as cur:
                    for stmt in _TRACKING_CORE_DDL:
                        await cur.execute(stmt)
                    for name in table_names:
                        await cur.execute(
                            "INSERT INTO backup_ctl.tracked_tables(table_name)"
                            " VALUES (%s) ON CONFLICT DO NOTHING",
                            (name,),
                        )
                    await cur.execute("SELECT backup_ctl.ensure_triggers()")
                await conn.commit()
            finally:
                await conn.close()
            self.tracking_ready = True
            logger.info("写入计数跟踪已就绪：%s", ", ".join(table_names))
        except Exception:
            self.tracking_ready = False
            logger.exception("写入计数元数据安装失败；增量复用禁用，所有表将实际 COPY")
        if not self.tracking_ready:
            return
        # 尽力而为：表被 DROP/重建后自动重挂触发器（需要超级用户权限）
        try:
            conn = await self._connect()
            try:
                async with conn.cursor() as cur:
                    for stmt in _TRACKING_EVENT_TRIGGER_DDL:
                        await cur.execute(stmt)
                await conn.commit()
            finally:
                await conn.close()
        except Exception:
            logger.warning(
                "事件触发器安装失败（需要超级用户）；表被 DROP/重建后需重启服务重装跟踪",
                exc_info=True,
            )

    def _holder_conn(self, job: BackupJob) -> psycopg.AsyncConnection:
        conn = self._holders.get(job.snapshot_id or "")
        if conn is None or conn.closed:
            raise SnapshotInvalidError("快照 holder 连接不存在，无法在快照内读取元数据")
        return conn

    async def read_write_counters(
        self, job: BackupJob, table_names: list[str]
    ) -> dict[str, int]:
        """在 holder 快照事务内读各表已提交写入计数（只读元数据小表）。"""
        if not self.tracking_ready:
            raise RuntimeError("写入计数跟踪未就绪")
        conn = self._holder_conn(job)
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT table_name, write_count"
                " FROM backup_ctl.table_write_counters"
                " WHERE table_name = ANY(%s)",
                (list(table_names),),
            )
            rows = await cur.fetchall()
        found = {name: int(cnt) for name, cnt in rows}
        return {name: found.get(name, 0) for name in table_names}

    async def read_table_schema(self, job: BackupJob, table_name: str) -> dict:
        """同一快照事务内读表 oid、列清单、计数触发器是否在位（不扫描业务表）。"""
        conn = self._holder_conn(job)
        async with conn.cursor() as cur:
            await cur.execute("SELECT to_regclass(%s)::oid", (f"public.{table_name}",))
            oid = (await cur.fetchone())[0]
            await cur.execute(
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_schema = 'public' AND table_name = %s"
                " ORDER BY ordinal_position",
                (table_name,),
            )
            columns = [r[0] for r in await cur.fetchall()]
            await cur.execute(
                "SELECT EXISTS ("
                "  SELECT 1 FROM pg_trigger"
                "  WHERE tgname = 'backup_ctl_track_write'"
                "    AND tgrelid = to_regclass(%s)"
                ")",
                (f"public.{table_name}",),
            )
            tracking = bool((await cur.fetchone())[0])
        return {
            "oid": int(oid) if oid is not None else None,
            "columns": columns,
            "tracking": tracking,
        }

    # ---------------- 导出 ----------------

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted: Callable[[], bool],
    ) -> ExportResult:
        if job.snapshot_id is None:
            raise SnapshotInvalidError("job 没有有效快照")

        conn = await self._connect()
        rows = 0
        size = 0
        try:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                    )
                    # SET TRANSACTION SNAPSHOT 不支持参数绑定，用 Literal 安全转义
                    await cur.execute(
                        sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                            sql.Literal(job.snapshot_id)
                        )
                    )
                except psycopg.Error as exc:
                    raise SnapshotInvalidError(
                        f"SET TRANSACTION SNAPSHOT 失败：{exc.diag.message_primary or exc}"
                    ) from exc
                copy_sql = sql.SQL("COPY {table} TO STDOUT (FORMAT CSV, HEADER true)").format(
                    table=sql.Identifier(table.table_name)
                )
                # 每批落盘后检查中断标记；标记有效则模拟"读表断线"：
                # 直接关闭连接（等价于网络断开/服务端终止），残文件由 manager 清理
                with open(dest_csv_path, "wb") as fp:
                    try:
                        async with cur.copy(copy_sql) as copy:
                            async for batch in copy:
                                fp.write(batch)
                                size += len(batch)
                                # COPY 的数据块不按行切，用换行符粗略计数
                                rows += batch.count(b"\n")
                                if is_interrupted():
                                    raise _SimulatedDisconnect()
                    except _SimulatedDisconnect as exc:
                        await _hard_close(conn)
                        raise TableExportError(
                            f"模拟读表断线：{table.table_name} 导出中途连接断开"
                        ) from exc
                    except psycopg.errors.QueryCanceled as exc:
                        # 例如 pg_terminate_backend 命中本连接
                        await _hard_close(conn)
                        raise TableExportError(
                            f"读表连接被取消：{exc.diag.message_primary or exc}"
                        ) from exc
                    except psycopg.Error as exc:
                        state = exc.sqlstate or ""
                        if state in _SNAPSHOT_DEAD_SQLSTATES:
                            raise SnapshotInvalidError(
                                f"快照不可用（SQLSTATE {state}）"
                            ) from exc
                        await _hard_close(conn)
                        raise TableExportError(
                            f"读表出错（SQLSTATE {state}）："
                            f"{exc.diag.message_primary or exc}"
                        ) from exc
        except SnapshotInvalidError:
            # 快照失效（如 SET TRANSACTION SNAPSHOT 被拒）：归还连接后向上抛
            await _hard_close(conn)
            raise
        except TableExportError:
            raise
        except Exception as exc:
            await _hard_close(conn)
            raise TableExportError(f"导出异常：{exc!r}") from exc
        else:
            try:
                await conn.rollback()
            finally:
                await conn.close()

        # HEADER 占一行，数据行数 = 换行数 - 1（COPY CSV 每行结尾都有换行）
        data_rows = max(0, rows - 1)
        return ExportResult(rows=data_rows, size_bytes=size)

    async def terminate_holder(self, job: BackupJob) -> None:
        """kill_snapshot 的真实实现：pg_terminate_backend 干掉 holder。"""
        if not job.snapshot_holder_pid:
            return
        admin = await self._connect()
        try:
            async with admin.cursor() as cur:
                await cur.execute(
                    "SELECT pg_terminate_backend(%s)",
                    (job.snapshot_holder_pid,),
                )
        finally:
            await admin.close()
        if job.snapshot_id:
            conn = self._holders.pop(job.snapshot_id, None)
            if conn is not None:
                await _hard_close(conn)


class _SimulatedDisconnect(Exception):
    """内部控制流：标记命中，主动断开导出连接。"""


async def _hard_close(conn: psycopg.AsyncConnection) -> None:
    try:
        # 不发优雅终止，直接关 socket，贴近真实断线语义
        await conn.close()
    except Exception:
        pass
