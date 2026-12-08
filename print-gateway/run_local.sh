#!/usr/bin/env bash
# 无 Docker 环境下的本地启动脚本（本沙箱实测用）。
# 生产/交付环境请优先使用 docker compose up。
set -euo pipefail
cd "$(dirname "$0")"

export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
# 沙箱里 pip 装在 /tmp/pyuser；本机若有系统 Flask 可忽略这行
export PYTHONUSERBASE="${PYTHONUSERBASE:-/tmp/pyuser}"
export ENABLE_TEST_HOOKS=1
export HTTP_TIMEOUT=3
export PRINTER_URL=http://127.0.0.1:8081/print
export JOB_URL_TPL=http://127.0.0.1:8081/jobs/{job_id}
export PRINTER_DELAY=2

python3 -m gunicorn --bind 0.0.0.0:8081 --workers 1 --threads 8 --timeout 120 \
  app.printer:app >/tmp/printer.log 2>&1 &
PRINTER_PID=$!
python3 -m gunicorn --bind 0.0.0.0:8080 --workers 1 --threads 8 --timeout 120 \
  app.gateway:app >/tmp/gateway.log 2>&1 &
GATEWAY_PID=$!

echo "printer pid=$PRINTER_PID (log /tmp/printer.log)"
echo "gateway pid=$GATEWAY_PID (log /tmp/gateway.log)"
echo "恢复页: http://127.0.0.1:8080/"
echo "停止: kill $GATEWAY_PID $PRINTER_PID"
