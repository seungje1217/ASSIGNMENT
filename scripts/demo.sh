#!/bin/sh
# 시연 영상용: eqA 폴더에서 검증 시나리오를 단계별로 실행한다. 단계마다 Enter (2~3초 간격을 두어야 각각 버전이 된다).
# 샘플 파일은 건드리지 않고 demo_* 파일만 만든다. 끝나면 demo_* 를 지우면 원상태.
cd "$(dirname "$0")/../T_drive/eqA" || exit 1
step() { printf '\n▶ %s  (Enter)' "$1"; read -r _; }

step "1) 새 CSV 생성";            printf 'ch,value\n1,10\n' > demo_result.csv
step "2) CSV 덮어쓰기";            printf 'ch,value\n1,20\n' > demo_result.csv
step "3) CSV 다시 덮어쓰기";       printf 'ch,value\n1,30\n' > demo_result.csv
step "4) 로그 생성";               echo "[INFO] start" > demo_log.txt
step "5) 로그 이어쓰기 (추가분만 전송)"; echo "[INFO] appended line" >> demo_log.txt
step "6) 짧게 생겼다 사라지는 tmp (내용 보관 및 생성·삭제 이력 확인)"
for i in 1 2 3 4 5; do echo "1 2 3" > demo_burst.tmp; sleep 0.5; rm demo_burst.tmp; sleep 0.5; done
step "7) CSV 삭제 → 대시보드에서 롤백"; rm demo_result.csv
echo "완료. 대시보드에서 demo_result.csv를 열어 이전 버전으로 롤백하세요."
