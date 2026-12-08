#!/bin/sh
# Agent 실행 파일 빌드. 결과: dist/eq-agent (명령줄), dist/EqAgent.app 또는 dist/EqAgent/ (GUI)
set -e
cd "$(dirname "$0")/.."
PY="${PYTHON:-.venv/bin/python}"
"$PY" -m pip install -q -r agent/requirements.txt 'pyinstaller>=6,<7'
"$PY" -m PyInstaller --noconfirm --clean --onefile --name eq-agent --specpath build agent/agent.py
"$PY" -m PyInstaller --noconfirm --clean --windowed --name EqAgent --specpath build agent/gui.py
