# 发布单 PostgreSQL 备份 API

发布明细导出断线后补齐备份的服务：一次备份从 **同一个 PostgreSQL 快照**并行导出
`publish_orders`（发布单）与 `publish_order_details`（关联明细）两份 CSV；
单表断线后 **30 秒补读窗口**内可单独重试失败表，已导好的表不重读；
两份 CSV 齐备才开放 ZIP 下载。全程业务写入照常，快照保证数据一致性。

**增量复用**：短时间内连续发起多份备份时，没改动的表不再重新 COPY——
建单时在**同一快照事务内**比对各表"已提交写入计数"（只读元数据小表，不扫描业务表），
与本次服务运行内最新发布的 ZIP 清单一致的表，直接复用旧 ZIP 里的 CSV；
有新增已提交写入的表才从本次快照实际 COPY。每单仍生成可独立下载的完整 ZIP，
作业详情里每表标明 `copied`（实际 COPY）/ `reused`（复用）。

## 一、架构与关键设计

```
POST /backups
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│ holder 连接：BEGIN REPEATABLE READ; SELECT pg_export_snapshot()│
│ 事务整单生命周期内保持打开 → 快照 id 不被回收                  │
└──────────────┬──────────────────────────────────────────────┘
               │ 同一 snapshot_id
               ▼
   复用判定（holder 快照事务内，只读元数据小表 + 系统目录，不扫业务表）
   SELECT table_name, write_count FROM backup_ctl.table_write_counters ...
               │
   ┌───────────┴────────────────────┐
   ▼                                ▼
 计数与最新发布 ZIP 的清单一致      计数变多 / 无旧包 / CSV 读不完整
 → 从旧 ZIP 解出 CSV 复用          → 导出连接 SET TRANSACTION SNAPSHOT 后
 （校验 sha256/行数/字节数）         COPY ... TO STDOUT (CSV, HEADER)
               │                                │
               └──────────────┬─────────────────┘
                              ▼
              两表都 DONE → 释放快照 → 打包 ZIP（CSV + manifest.json）
              → 登记为"最新发布"，供下一单做复用来源
```

### 需求点如何落地

| 需求 | 实现 |
| --- | --- |
| 两条连接同一快照并行导出 | holder 事务 `pg_export_snapshot()` 取快照；两表各开独立连接 `SET TRANSACTION SNAPSHOT` 复用，协程并行（`app/pg_backend.py`） |
| 业务写入照常 | 快照事务只读、不持有写锁；REPEATABLE READ 快照对新写入不可见，业务表正常增删改 |
| 已导好的发布单不重读 | `TableState.DONE` 的表在重试路径直接幂等返回，每表独立尝试锁，互不影响 |
| 30 秒补读窗口 | 断线时刻 `failed_at` 记 `monotonic` 时间；后台巡检协程 + 重试入口双重校验窗口（`RETRY_WINDOW_SECONDS=30`） |
| 单独重试失败表、沿用原快照 | `POST /jobs/{id}/retry` 只重跑指定表，导出连接仍 `SET TRANSACTION SNAPSHOT` 原 id |
| 快照失效 → 整单失败并释放快照 | holder 被 `pg_terminate_backend` 终止后置 `snapshot_dead`，重试返回 409，作业 FAILED 并 ROLLBACK 释放 |
| 窗口到期未导齐 → 整单失败 | 巡检协程到期自动 FAILED；到期后重试返回 410 |
| 两份 CSV 齐备才开放 ZIP | `zip_path_if_ready` 门禁，未齐备下载返回 409；齐备时自动打包 |
| 可查表状态、模拟断线 | `/jobs`、`/jobs/{id}`、`/tables`；`simulate-disconnect`（批次间隙硬关连接）、`kill-snapshot` |
| **没改动的表复用旧 ZIP** | 见下节"增量复用" |
| **建单指定断线表照常 COPY** | `fail_tables` 中的表跳过复用判定，强制走 COPY + 断线/补读流程 |

### 增量复用：怎么判定"表没改动"（不扫描业务表）

1. **已提交写入计数**：`backup_ctl.table_write_counters` 是一张元数据小表，
   每张业务表上的**语句级触发器**（INSERT/UPDATE/DELETE/TRUNCATE）在
   **与业务写入同一个事务**里把对应计数 +1。因此：
   - 普通 SQL 的 INSERT/UPDATE/DELETE 全部计入；
   - **未提交或已回滚的写入不计数**（触发器改动随事务一起回滚），不妨碍复用；
   - 计数与业务数据原子提交，任何快照看到的计数和数据必然一致。
2. **判定在同一快照事务内**：建单拿到快照后，在 holder 事务里读这张小表，
   与"本次服务运行内最新发布的 ZIP"里 `manifest.json` 记录的计数比对：
   - 本次快照看到的计数 **变多** → 该表从本次快照 `COPY`；
   - 计数 **一致** → 两个快照间该表没有已提交写入，内容必然相同 → 复用旧 CSV；
   - 计数变少（计数表被重置等异常）→ 保守回退 `COPY`。
3. **复用来源**：进程内登记"最新发布的 ZIP"（打包成功时更新），
   建单时取当时最新的一单；**不跨服务重启**（重启后首单自然全量 COPY）。
4. **旧包读失败回退**：来源 ZIP 找不到、`manifest.json` 读不出 → 整单全量 COPY；
   某份 CSV 解包时 CRC/行数/字节数/sha256 任一校验不符 → **仅该表**回退 COPY，
   其余表照复用。
5. **DDL 兜底**（不计入写入计数，单独防线）：判定同时比对
   表 oid（DROP/重建会变化）、列清单（加减列会变化）、计数触发器是否仍在
   （表被重建且未重挂时计数不可信），任一不符 → COPY。
   另有事件触发器在 `CREATE/ALTER TABLE` 后自动重挂计数触发器。
6. **每单 ZIP 独立完整**：复用的 CSV 会物化到本单目录再打包，
   ZIP 内含全部 CSV + `manifest.json`（记录每表 copied/reused、行数、
   sha256、写入计数、来源单号），不依赖旧包即可独立下载/校验。

### 断线模拟的真实度

`simulate-disconnect` 不是打个标记假装失败，而是在 `COPY` 流式读取的批次间隙
**直接关闭导出连接的 socket**（不发终止消息），等价于网络断开；
`.partial` 残文件由管理器清理，补读重新走完整 COPY 但复用原快照。
`kill-snapshot` 则真实执行 `SELECT pg_terminate_backend(<holder pid>)`。

### 目录结构

```
backup_api/
├── app/
│   ├── config.py          # 环境变量配置
│   ├── models.py          # 作业/表状态机（纯标准库）
│   ├── manager.py         # 核心：快照生命周期、复用判定、补读窗口、ZIP 门禁（纯标准库）
│   ├── pg_backend.py      # psycopg3 适配层（快照事务 + COPY 导出 + 写入计数元数据）
│   └── main.py            # FastAPI 路由
├── sql/                   # 样例库结构 + 20 万行种子数据 + 写入计数元数据
├── tests/
│   ├── fake_backend.py    # 内存假后端（离线自测用）
│   ├── test_core.py       # 核心逻辑 16 项离线自测（无需任何第三方库）
│   ├── test_integration_pg.py  # 真实 PG 集成测试（容器内运行）
│   └── smoke.sh           # /docs 等价的 curl 端到端冒烟
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## 二、启动

```bash
cd backup_api
docker compose up --build -d
# 数据库首次启动自动建表、灌入 2000 发布单 + 20 万明细、安装写入计数触发器
# （已有数据卷不会重跑 initdb 脚本，API 启动时也会幂等安装同样的元数据）
```

- API 文档（Swagger UI，可直接发起全部操作）：<http://localhost:8000/docs>
- 健康检查：`GET /health`

## 三、/docs 操作流程

### 流程 A：正常备份 + 业务并发写入

1. `POST /backups`，body 留空或 `{}` → 返回 `job_id`
2. 备份进行中调用 `POST /demo/business-write` 多次（模拟业务照常写入）
3. `GET /jobs/{job_id}` 轮询到 `SUCCEEDED`，观察两表 `rows_exported` 不含新写入
4. `GET /jobs/{job_id}/download` 下载 ZIP（内含 orders.csv、details.csv、manifest.json）

### 流程 B：断线 → 30 秒窗口内补读（值班员补齐场景）

1. `POST /backups`，body：`{"fail_tables": ["details"]}`（details 首跑即断线）
2. `GET /jobs/{job_id}` 看到：`orders=DONE`、`details=FAILED`，
   响应里带 `retry_window_left_seconds` 倒计时
3. 此时调下载接口返回 **409**（只有一份 CSV）
4. 30 秒内 `POST /jobs/{job_id}/retry`，body：`{"table": "details"}`
   - 可加 `"fail_again": true` 模拟反复断线（窗口内允许多次）
5. 轮询到 `SUCCEEDED` 后下载 ZIP；orders 的 attempts 始终为 1，没有重读

### 流程 C：导出进行中临时挂断线

1. `POST /backups` 发起后立刻调 `POST /jobs/{job_id}/simulate-disconnect`，
   body：`{"table": "orders"}`
2. 该表下一个 COPY 批次硬断连接，进入补读窗口，后续同流程 B

### 流程 D：快照失效 / 窗口到期

- 快照失效：`POST /jobs/{job_id}/kill-snapshot` → 整单 `FAILED`，
  此后 retry 返回 **409**，快照已释放
- 窗口到期：流程 B 断线后等待 30 秒不补读 → 巡检自动置 `FAILED`，
  此后 retry 返回 **410 Gone**

### 流程 E：连续备份看增量复用

1. `POST /backups` 发起第一单（无来源，两表 `action=copied`）
2. 不再做任何写入，立刻 `POST /backups` 第二单 →
   `GET /jobs/{job_id}` 看到两表 `action=reused`、`attempts=0`、
   `reuse_source_job_id` 指向第一单；ZIP 照常完整可下载
3. 调一次 `POST /demo/business-write` 后再 `POST /backups` →
   两表 `action=copied`（看到了新的已提交写入）
4. 删掉 `data/<job_id>/backup_<job_id>.zip` 后再备份 → 整单回退 `copied`

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/backups` | 发起备份，可选 `fail_tables` 首跑断线；未变更的表自动复用最新发布的 ZIP |
| GET | `/jobs` | 全部作业 |
| GET | `/jobs/{id}` | 作业与各表状态（含补读倒计时、每表 `action`=copied/reused、`reuse_source_job_id`、`write_count_seen`） |
| GET | `/tables` | 表清单与作业汇总（含 `incremental_reuse` 是否就绪） |
| POST | `/jobs/{id}/retry` | 窗口内补读指定表 |
| POST | `/jobs/{id}/simulate-disconnect` | 模拟某表读表断线 |
| POST | `/jobs/{id}/kill-snapshot` | 模拟快照 holder 失效 |
| GET | `/jobs/{id}/download` | 下载 ZIP（两份 CSV 齐备才 200，否则 409） |
| POST | `/demo/business-write` | 模拟业务持续写入 |
| GET | `/health` | 健康检查 |

## 五、测试

### 离线核心自测（任何装有 Python 3.11 的环境，无需 Docker/PG/第三方库）

```bash
python3 -m unittest tests.test_core -v
```

18 个用例：同快照并行 + ZIP 门禁、断线补读不重读已完成表、窗口到期失败、
快照失效拒绝补读、并发写入对快照不可见、ZIP 未齐备拒绝下载、
重试幂等与参数校验、窗口内反复断线后恢复、导出进行中动态挂断线，
以及增量复用的 9 项：**连续备份整单复用（含链式）、已提交写入只 COPY 变更表、
回滚/未提交不妨碍复用、取快照后提交写入本单照复用下一单 COPY、
找不到旧包整单回退 COPY、旧包 CSV 读不完整单表回退 COPY、
建单指定断线表强制 COPY 且补读仍用原快照、计数未就绪整单回退、
复用登记不跨服务重启**。

### 真实 PostgreSQL 集成测试

```bash
docker compose --profile test run --rm api-test
```

在真实 PG 上额外验证：触发器只计已提交写入、快照事务内判定、
表 DROP 重建后 oid 兜底 + 事件触发器自动重挂。

或服务启动后：

```bash
docker compose exec api sh tests/smoke.sh
```

## 六、实测与待补说明（如实记录）

**已在当前环境实测通过（离线，纯标准库）：**

- 18 项核心逻辑自测全部通过，覆盖并行性（导出时间区间重叠断言）、
  同快照复用、断线补读、窗口到期、快照失效、ZIP 门禁、并发写入快照隔离，
  以及增量复用的全部判定分支（连续备份复用、变更表 COPY、回滚/未提交不计数、
  取快照后提交写入、旧包丢失/CSV 截断回退、断线表强制 COPY、
  计数未就绪回退、重启不跨运行复用）
- 全部模块 `py_compile` 编译通过；Dockerfile / compose / SQL 静态核对

**当前环境限制（无 docker、无 PostgreSQL 服务端、无 pip、无外网），
以下只能在有 Docker 的验收环境补测，代码与脚本已就绪：**

- 真实 PG 的 `pg_export_snapshot` / `SET TRANSACTION SNAPSHOT` 行为
  （`tests/test_integration_pg.py`）
- 真实 PG 的触发器计数、事件触发器自动重挂、psycopg3 真实 COPY 流
- FastAPI 全链路 HTTP 状态码与连续备份复用冒烟（`tests/smoke.sh`）
- 容器镜像构建与 compose 编排

**已知取舍 / 后续可增强：**

- 变更判定依赖触发器计数：普通 SQL 会话的 DML 全部计入，但
  `session_replication_role='replica'`、超级用户显式禁用触发器等绕过手段
  不计数（属运维事故范畴；判定时会检查触发器是否在位，被 DROP 的表回退 COPY）
- 计数触发器让每条写业务的 SQL 语句多一次小表 upsert；同一时刻写同一张表的
  并发事务会在计数行上串行（行锁）。对演示场景可忽略；高并发同表写入的生产
  场景可换成逻辑解码（WAL）方案，判定接口无需变化
- 计数是语句级的：影响 0 行的 UPDATE 也会 +1，可能多触发一次保守 COPY
  （安全，不错用旧数据）
- 复用登记在进程内存，API 重启后首单全量 COPY（符合"同一次服务运行内"的设定）；
  作业状态同样在内存，重启后历史作业丢失（CSV/ZIP 文件仍在磁盘）
- 事件触发器需要超级用户；装不上时仅失去"表被 DROP/重建后自动重挂触发器"
  的自愈能力（此时该表永远走 COPY，不会错用旧数据），重启服务可重装
- 补读窗口固定从**首次断线**起算 30 秒（符合需求字面）；若希望每次断线刷新窗口，
  调整 `TableState.mark_failed` 的计时策略即可
- 目前固定导出两张表；扩展更多表只需在 `models.EXPORT_TABLES` 登记，
  启动时 `ensure_tracking` 会自动给新表挂计数触发器
