#!/bin/sh
# 端到端冒烟脚本：在 api 容器内执行（apk add --no-cache curl 已在镜像里）
# 用法：docker compose exec api sh tests/smoke.sh
set -eu

BASE="${BASE:-http://localhost:8000}"
BACKUP_DIR="${BACKUP_DIR:-/data/backups}"
say() { printf '\n=== %s ===\n' "$1"; }
new_job() { # 发起备份并等待结束，打印 job_id
  JOB=$(curl -fsS -X POST "$BASE/backups" -H 'Content-Type: application/json' -d "$1" \
    | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
  python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(200):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)
else:
    raise SystemExit(f"job {job} 未结束")
PY
  echo "$JOB"
}
show_actions() { # 打印并返回每表 action
  python - "$BASE" "$1" <<'PY'
import json, sys, urllib.request
with urllib.request.urlopen(f"{sys.argv[1]}/jobs/{sys.argv[2]}") as r:
    d = json.load(r)
print(json.dumps({k: v["action"] for k, v in d["tables"].items()}, ensure_ascii=False))
PY
}

say "1. 健康检查"
curl -fsS "$BASE/health"

say "2. 发起备份，details 首跑即模拟断线"
JOB=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job_id=$JOB"

say "3. 备份期间模拟业务写入（应照常成功，且不进快照）"
curl -fsS -X POST "$BASE/demo/business-write" \
  -H 'Content-Type: application/json' -d '{"orders": 3, "details_per_order": 50}'
echo

say "4. 轮询直到 details=FAILED，orders=DONE"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    statuses = {k: v["status"] for k, v in d["tables"].items()}
    print(statuses)
    if statuses["details"] == "FAILED" and statuses["orders"] == "DONE":
        print("窗口剩余秒数:",
              d["tables"]["details"].get("retry_window_left_seconds"))
        break
    time.sleep(0.3)
else:
    raise SystemExit("等不到 details FAILED")
PY

say "5. 此时下载 ZIP 应被拒绝（409）"
curl -s -o /dev/null -w "http_status=%{http_code}\n" "$BASE/jobs/$JOB/download"

say "6. 30 秒窗口内补读 details（沿用原快照）"
curl -fsS -X POST "$BASE/jobs/$JOB/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'
echo

say "7. 轮询直到 SUCCEEDED 并下载 ZIP"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        print(json.dumps(d, ensure_ascii=False, indent=2))
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)
urllib.request.urlretrieve(f"{base}/jobs/{job}/download", "/tmp/backup.zip")
PY
python - <<'PY'
import zipfile
with zipfile.ZipFile("/tmp/backup.zip") as zf:
    print("ZIP 内容:", zf.namelist())
    assert sorted(zf.namelist()) == ["details.csv", "manifest.json", "orders.csv"]
PY

say "8. 快照失效场景：新建一单并 kill-snapshot，应整单 FAILED"
JOB2=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
sleep 1
curl -fsS -X POST "$BASE/jobs/$JOB2/kill-snapshot" | python -m json.tool
curl -s -o /dev/null -w "失效后补读 http_status=%{http_code}（预期 409）\n" \
  -X POST "$BASE/jobs/$JOB2/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'

say "9. 连续备份：先补一单对齐计数，紧接着的一单应全部 reused"
JOB3=$(new_job '{}')
echo "对齐单 job_id=$JOB3 actions=$(show_actions "$JOB3")"
JOB4=$(new_job '{}')
ACTIONS=$(show_actions "$JOB4")
echo "连续单 job_id=$JOB4 actions=$ACTIONS"
[ "$ACTIONS" = '{"orders": "reused", "details": "reused"}' ] || {
  echo "预期两表都 reused，实际 $ACTIONS"; exit 1; }
python - "$BASE" "$JOB4" "$JOB3" <<'PY'
import json, sys, urllib.request
with urllib.request.urlopen(f"{sys.argv[1]}/jobs/{sys.argv[2]}") as r:
    d = json.load(r)
assert d["reuse_source_job_id"] == sys.argv[3], d["reuse_source_job_id"]
print("reuse_source_job_id =", d["reuse_source_job_id"], "（指向上一步发布的 ZIP）")
PY

say "10. 业务写入后再备：两表应全部 copied"
curl -fsS -X POST "$BASE/demo/business-write" \
  -H 'Content-Type: application/json' -d '{"orders": 2, "details_per_order": 10}'
echo
JOB5=$(new_job '{}')
ACTIONS=$(show_actions "$JOB5")
echo "写入后 job_id=$JOB5 actions=$ACTIONS"
[ "$ACTIONS" = '{"orders": "copied", "details": "copied"}' ] || {
  echo "预期两表都 copied，实际 $ACTIONS"; exit 1; }

say "11. 删掉最新发布的 ZIP（模拟旧包丢失）：下一单应回退全量 copied"
rm -f "$BACKUP_DIR/$JOB5/backup_$JOB5.zip"
JOB6=$(new_job '{}')
ACTIONS=$(show_actions "$JOB6")
echo "旧包丢失后 job_id=$JOB6 actions=$ACTIONS"
[ "$ACTIONS" = '{"orders": "copied", "details": "copied"}' ] || {
  echo "预期两表都 copied，实际 $ACTIONS"; exit 1; }

say "ALL SMOKE CHECKS PASSED"
