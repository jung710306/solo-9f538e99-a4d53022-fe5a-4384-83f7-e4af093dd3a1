#!/usr/bin/env bash
# 在单条前台命令内拉起 receiver + web，跑联调测试，最后统一收尾。
set -u
cd "$(dirname "$0")/.."
ROOT="$PWD"

cleanup() {
  [ -n "${RECV_PID:-}" ] && kill "$RECV_PID" 2>/dev/null
  [ -n "${WEB_PID:-}" ] && kill "$WEB_PID" 2>/dev/null
}
trap cleanup EXIT

mkdir -p shared/diag
rm -f shared/control.fifo shared/status.json shared/diag/*.log

FD_LIMIT=24 DIAG_INIT=4 \
CONTROL_FIFO="$ROOT/shared/control.fifo" \
STATUS_FILE="$ROOT/shared/status.json" \
SHARED_DIR="$ROOT/shared" \
RECV_HOST=0.0.0.0 RECV_PORT=9000 \
  python3 -I receiver/receiver.py > /tmp/it_recv.log 2>&1 &
RECV_PID=$!

for _ in $(seq 1 30); do [ -f shared/status.json ] && break; sleep 0.2; done

RECV_HOST=127.0.0.1 RECV_PORT=9000 \
CONTROL_FIFO="$ROOT/shared/control.fifo" \
STATUS_FILE="$ROOT/shared/status.json" WEB_PORT=8000 \
  python3 web/app.py > /tmp/it_web.log 2>&1 &
WEB_PID=$!

for _ in $(seq 1 30); do
  curl -s -o /dev/null http://127.0.0.1:8000/ && break
  sleep 0.2
done

python3 -I tests/web_api_test.py
RC1=$?

echo "==== 生命周期验收（空闲写入 / 满额变化 / 强停重启，自带独立端口与临时卷）===="
LIFECYCLE_RECV_PORT="${LIFECYCLE_RECV_PORT:-19010}" \
LIFECYCLE_WEB_PORT="${LIFECYCLE_WEB_PORT:-8011}" \
  python3 -I tests/lifecycle_test.py
RC2=$?

echo "---- receiver 日志（非 accept 行）----"
grep -v "accept 失败" /tmp/it_recv.log | tail -15
echo "---- accept 失败总数 ----"
grep -c "accept 失败" /tmp/it_recv.log || true
if [ "$RC1" -ne 0 ] || [ "$RC2" -ne 0 ]; then
  echo "联调失败: web_api_test RC=$RC1, lifecycle RC=$RC2"
  exit 1
fi
echo "全部联调通过：web_api_test 与 lifecycle_test 均为 0"
exit 0
