#!/bin/sh
# 장비 4대의 Agent를 한 번에 실행한다. Ctrl+C로 모두 종료.
cd "$(dirname "$0")/.." || exit 1
PY="${PYTHON:-.venv/bin/python}"
mkdir -p T_drive/eqD/archive  # git은 빈 폴더를 저장하지 않는다
trap 'kill 0' INT TERM EXIT
for d in eqA eqB eqC eqD; do
  AGENT_KEY="demo-key-$d" "$PY" agent/agent.py --device "$d" &
done
wait
