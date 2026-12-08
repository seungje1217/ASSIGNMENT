# 장비 데이터 수집 Agent & Data Server

> 장비 PC의 파일 변경을 실시간으로 모아, 버전 이력과 롤백까지 제공하는 수집 시스템

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Django](https://img.shields.io/badge/Django-5.2-092E20?style=flat-square&logo=django)
![Celery](https://img.shields.io/badge/Celery-5.5-37814A?style=flat-square&logo=celery&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Tests](https://img.shields.io/badge/tests-41-brightgreen?style=flat-square)

장비 PC의 `T_drive/<장비>` 폴더에서 생기는 생성·수정·삭제를 Agent가 감지해 단방향 HTTP로 보내고, Data Server가 파일 내용과 이력을 보관합니다. 웹 대시보드에서 장비별 폴더, 버전 이력, Agent 상태를 확인하고 이전 버전으로 되돌릴 수 있습니다.

---

## Screenshots

| 대시보드 | 버전 이력과 롤백 |
|---|---|
| ![대시보드](docs/screenshots/dashboard.jpg) | ![버전 이력](docs/screenshots/history-rollback.jpg) |

---

## Features

### 수집 (Agent)

| 기능 | 설명 |
|------|------|
| 실시간 감시 | OS 파일 이벤트 + 30초 주기 비교, 모든 파일 형식 |
| 효율 전송 | 끝에 누적되는 파일은 늘어난 부분만, 4MB보다 크면 조각 전송 |
| 재전송 | 서버가 끊기거나 처리에 실패해도 다시 전송 |
| 짧게 존재하는 수치 파일 | `.tmp`는 감지 즉시 디스크 큐에 보관, 생성·삭제 순서대로 전송 |
| GUI · 실행 파일 | tkinter 화면, PyInstaller 빌드 |

### 보관 (Data Server)

| 기능 | 설명 |
|------|------|
| 장비 인증 | 장비별 키 HMAC-SHA256 서명 |
| 비동기 처리 | 수신 기록 후 202, 저장과 버전 기록은 Celery |
| 버전 이력 | 이전 버전 보존, 내용 해시 기준 gzip 저장 |

### 대시보드

| 기능 | 설명 |
|------|------|
| 디렉토리 탐색 | 빈 폴더와 삭제된 파일까지 표시 |
| 롤백 | 새 버전으로 추가, 수행자와 원본 버전 기록 |
| 실시간 상태 | Agent 연결 상태, 대기·실패 건수, 최근 동기화 |

---

## Architecture

```
T_drive/eqX ─▶ Agent ──HTTP+HMAC──▶ Django API ──▶ RabbitMQ ──▶ Celery Worker
                                      │  (수신함 기록 후 202)              │
                                      └────────▶ PostgreSQL + 파일 저장소 ◀┘
                                                        │
                                                    웹 대시보드
```

## 통신 구조

"단방향"은 **연결을 시작하는 쪽이 Agent뿐**이라는 뜻입니다. 서버는 받은 요청에 응답만 하고, 장비 PC에는 열어 둘 포트가 없습니다. 프록시 서버를 말하는 것이 아니며, 데이터가 물리적으로 한 방향으로만 흐르는 장치(데이터 다이오드)와도 다릅니다(HTTP는 응답이 돌아옵니다).

HTTP는 과제의 지정 조건입니다. 장비 PC의 나가는 연결만 허용하면 되고, 응답 코드를 수신 확인으로 쓸 수 있으며, HTTPS로 올리기 쉽다는 점에서도 맞습니다.

## Tech Stack

| 기술 | 역할 | 선택 이유 |
|---|---|---|
| Python | Agent, 서버 | 과제 지정 |
| Django | 수신 API, 대시보드, ORM | 과제 지정. 로그인·템플릿·트랜잭션이 내장 |
| Celery | 파일 저장·버전 기록 | 과제 지정 |
| RabbitMQ | 메시지 브로커 | durable 큐, ack, 재전달로 작업 유실 방지 |
| PostgreSQL | 이력·상태 저장 | 여러 워커의 동시 쓰기, 행 잠금(`SELECT FOR UPDATE`) |
| watchdog | 파일 변경 감지 | Windows·macOS·Linux의 OS 파일 이벤트를 같은 코드로 사용 |
| tkinter | Agent GUI | Python 표준 라이브러리 |
| PyInstaller | 실행 파일 | 장비 PC에 Python 설치 불필요 |
| gunicorn | 웹 서버 | 운영용 WSGI 서버 |

## Project Structure

```
agent/            장비 PC에서 실행: 감시·전송(agent.py), GUI(gui.py), 테스트
server/
  config/         Django·Celery 설정
  collector/      수신 API, 인증, 저장, 작업, 대시보드, 테스트
scripts/          Agent 4대 실행, 시연, 실행 파일 빌드, 인증서
T_drive/          장비별 샘플 데이터
```

## Getting Started

필요: Docker, Python 3.10 이상. 순서대로 서버 실행, Agent 설치, Agent 4대 실행입니다.

```bash
docker compose up -d --build
```

```bash
python3 -m venv .venv && .venv/bin/pip install -r agent/requirements.txt
```

```bash
./scripts/run_agents.sh
```

- 대시보드: http://localhost:8000 (`임승제` / `admin`)
- RabbitMQ 관리 화면: http://localhost:15672 (`guest` / `guest`)
- 시연 시나리오: `./scripts/demo.sh`
- Agent 하나만: `AGENT_KEY=demo-key-eqA .venv/bin/python agent/agent.py --device eqA`
- 초기화: `docker compose down -v` (Agent는 서버가 초기화된 것을 알아채고 다시 전송합니다)

`docker-compose.yml`의 계정·키는 로컬 시연용입니다.

### Agent GUI와 실행 파일

```bash
.venv/bin/python agent/gui.py
```

```bash
./scripts/build_agent.sh
```

- GUI는 서버 주소·장비·키·감시 폴더를 입력해 시작/중지하고 로그를 봅니다. 키는 파일에 저장하지 않습니다.
- 빌드 결과: `dist/eq-agent`(명령줄), `dist/EqAgent.app`(GUI). 장비 PC에 Python이 없어도 실행됩니다.
- PyInstaller는 빌드한 운영체제용만 만듭니다. Windows 장비 PC용은 Windows에서 같은 명령으로 빌드해야 합니다.
- GUI는 Tk가 필요합니다(macOS Homebrew: `brew install python-tk@3.12`).

### HTTPS로 실행

```bash
./scripts/make_cert.sh && docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d
```

```bash
AGENT_KEY=demo-key-eqA .venv/bin/python agent/agent.py --device eqA --server https://localhost:8000 --cafile certs/server.crt
```

## Testing

```bash
docker compose exec web python manage.py test collector
```

```bash
cd agent && ../.venv/bin/python -m unittest test_agent
```

## 요구사항 대응

| 과제 항목 | 구현 | 코드 |
|---|---|---|
| 3-1 장비 폴더 실시간 감시 | 장비마다 Agent 하나(watchdog + 30초 주기 비교) | `agent/agent.py` |
| 3-1 생성·수정·삭제 전송, 모든 형식 | 확장자 제한 없이 바이트 그대로 전송 | `agent/agent.py` |
| 3-1 단방향 HTTP + 인증 | 장비별 키 HMAC-SHA256 서명 | `server/collector/auth.py` |
| 3-2 인증·수신 후 Celery 처리 | 수신함 기록 → 202 → 워커가 저장·버전 기록 | `api.py`, `tasks.py` |
| 3-2 이력 기록, 이전 버전 보존 | 추가 전용 `Version`, 내용 해시 저장 | `models.py`, `services.py` |
| 3-3 디렉토리 탐색, 버전 이력 | 트리(빈 폴더 포함), 파일별 버전 표·미리보기 | `views.py`, `templates/` |
| 3-3 롤백과 롤백 이력 | 새 버전으로 추가, 수행자·원본 기록 | `services.py` |
| 3-3 실시간 상태 | heartbeat, 최근 동기화 목록 | `api.py`, `index.html` |
| 5 선택: 실행 파일, GUI | PyInstaller, tkinter | `scripts/build_agent.sh`, `agent/gui.py` |

**감시 루트 해석** — 실제 현장은 장비 PC마다 Agent가 설치되므로, Agent 하나가 `T_drive/<장비>` 하나를 맡고(`--root`로 변경) 장비별 키를 씁니다. 시연에서는 `scripts/run_agents.sh`가 네 대를 한 번에 띄웁니다.

## 장비 폴더 (샘플 데이터 기준 추정)

과제 설명에는 장비 종류가 없어, 동봉 파일의 컬럼과 로그를 보고 추정했습니다. 코드는 장비 종류에 의존하지 않습니다.

| 폴더 | 파일에서 보이는 것 | 추정 | 구조 |
|---|---|---|---|
| `eqA` | 채널 CH1~4의 `reading`(mV), 교정 로그와 온도 | 다채널 전압 신호 계측 장비 | 평면 |
| `eqB` | `run_id`, `peak_pos`, `intensity`, `snr`, 교정 파일 | 피크를 측정하는 분석 장비(회절·분광 계열) | 날짜/run |
| `eqC` | `cycle`, `voltage_v`, `capacity_mah`, `CHARGE`/`REST` | 배터리 충방전 시험기 | 채널별 + 설정 |
| `eqD` | 시료별 온도·압력·PASS, 검출기 덤프, 센서 로그 | 시료 배치 검사 장비 | 배치 + 빈 보관 폴더 |

## 현장 환경 조건 대응

| 조건 | 대응 |
|---|---|
| `.csv` 반복 덮어쓰기 | 1초간 변화가 없을 때 읽고, 읽는 중 바뀌면 다시 읽음. 내용(sha256)이 같으면 버전을 만들지 않음 |
| `.txt` 끝에 누적 | 앞부분이 이전 내용과 같으면 늘어난 부분만 전송. 확장자가 아니라 내용으로 판단. 계속 써지는 파일도 10초마다 한 번은 전송 |
| `.tmp` 잦은 생성·삭제 | 생성·변경 감지 즉시 스냅샷 보관. 원본이 삭제되어도 내용과 삭제 이력을 순서대로 전송하고, 재시작 후 미전송 큐 복구 |
| 장비 PC 용량 제약 | 평소에는 지문만 기록. 내용 사본은 `.tmp`와 서버가 끊긴 동안의 파일만 큐에 보관(기본 64MiB·4,096건 상한). 서버는 같은 내용을 한 번만 저장 |

## 설계 결정

**인증** — 장비별 API 키로 `시각·메서드·경로·본문 해시`를 HMAC-SHA256 서명합니다. 키가 네트워크에 실리지 않고, 본문을 바꾸면 거부되며, 5분이 지난 요청은 받지 않습니다. 그 안의 재전송은 `event_id` 고유 제약으로 무시됩니다. 각 키는 자기 장비의 파일만 바꿀 수 있습니다. 서버 DB의 키는 `SECRET_KEY`로 암호화해 저장하고, 대시보드 로그인은 5번 틀리면 5분간 막습니다.

**수신함(inbox) 후 비동기 처리** — API는 원본을 임시 저장하고 `Event` 행을 남긴 뒤 202를 돌려줍니다. 파일 저장과 버전 기록은 Celery가 합니다. RabbitMQ에는 "이 장비를 처리하라"는 신호만 보내므로 메시지가 중복되거나 순서가 바뀌어도 결과가 같습니다. 워커는 장비 행을 잠그고 수신 순서대로 반영합니다.

**유실 방지** — durable 큐, publisher confirm, `acks_late`, 워커 비정상 종료 시 재전달. 발행에 실패한 이벤트는 Agent 재전송이나 heartbeat가 다시 발행합니다.

**Agent는 상태 비교 방식** — 감시 이벤트는 "다시 보라"는 신호일 뿐이고, 보낼 내용은 현재 파일과 마지막 전송 상태를 비교해 정합니다. 시작 시와 30초마다 전체를 비교해 놓친 이벤트(재시작, 네트워크 드라이브)를 복구합니다. 감시 폴더 자체가 사라지면 "전부 삭제"로 보지 않습니다.

**내용 주소 저장 + 추가 전용 이력** — 파일은 sha256 이름으로 저장합니다. 롤백은 과거 해시를 가리키는 새 버전을 추가하는 것이라 이력이 지워지지 않고, 수행자·시각·원본 버전이 남습니다. 통신이 단방향이므로 롤백은 서버의 활성 버전만 바꿉니다.

**파일과 폴더의 전환** — 같은 경로의 파일이 폴더로 바뀌면 기존 파일에 삭제 버전을 추가하고, 폴더 옆의 "이전 파일 이력"에서 과거 내용과 다운로드를 확인할 수 있습니다. 하위 항목이 남아 있으면 파일로의 롤백은 409로 거부하며, 하위 항목이 삭제된 뒤에는 복원할 수 있습니다.

**보관 큐** — `.tmp`는 감지 즉시, 일반 파일은 서버에 닿지 않을 때 사본을 `<장비>.spool/`에 담고 SQLite에 전송 순서를 남깁니다. 서버가 202로 수신하면 지웁니다. 이어 쓴 파일은 사본을 하나로 합치고, 서버가 거절한 경로는 남겨 둔 채 다른 파일을 계속 보냅니다. 상한(`--spool-max-mb`, 기본 64MiB)보다 큰 파일은 원본에서 조각으로 바로 보냅니다.

**실시간 상태** — Agent가 5초마다 heartbeat를 보내고 15초간 없으면 "끊김"입니다. 대시보드는 2초마다 갱신합니다. WebSocket 없이 요구사항을 충족합니다.

**큰 파일** — 4MB보다 크면 조각으로 올린 뒤 확정합니다. 중간에 끊기면 Agent가 켜져 있는 동안은 받은 곳부터 이어서 보냅니다. 서버는 전체 해시가 맞아야 받아들이고, 어느 쪽도 파일을 통째로 메모리에 올리지 않습니다.

**실패한 이벤트 재전송** — 202 이후 서버 처리에 실패하면, heartbeat 응답에 해당 경로를 실어 Agent가 다시 보냅니다(단방향 통신 유지). 서버 DB가 초기화된 경우에도 Agent가 알아채고 전부 다시 보냅니다.

**압축 저장** — 저장소는 gzip으로 압축합니다. 텍스트 로그는 크게 줄고, 난수성 `.bin`은 거의 줄지 않습니다.

**심볼릭 링크 제외** — 이벤트 수신뿐 아니라 파일 해시 계산·업로드 직전에도 검증합니다. POSIX에서는 상위 폴더까지 `O_NOFOLLOW`로 열고, 다른 플랫폼에서도 열린 파일과 현재 경로를 대조합니다. 기존 파일이나 상위 폴더가 링크로 교체되어도 외부 내용을 읽지 않습니다.

## 한계와 개선 방향

- 일반 파일은 안정화 대기(1초) 중의 중간 내용은 남지 않습니다. 끊긴 동안의 중간본은 보관 큐 상한까지만 남깁니다.
- 조각 전송 이어받기는 Agent를 다시 켜면 처음부터입니다.
- 누적 로그 저장은 압축으로 줄였을 뿐, 버전 수 × 파일 크기로 늘어납니다.
- OS 이벤트 전달 전에 사라진 `.tmp`, Agent가 꺼진 동안 생성·삭제된 파일, 큐 상한 초과 후 사라진 내용은 복구할 수 없습니다.
- 이름 변경은 삭제 + 생성으로 기록됩니다. 파일 화면에는 같은 내용이 지워진 경로를 "이전 이름"으로 추정해 연결합니다.
- 이벤트 기록과 이전 버전은 계속 쌓입니다(보존 정책 없음).
- 계정과 장비 키는 시험용입니다. 운영에서는 장비 키 발급·폐기, `SECRET_KEY` 분리 보관, TLS 적용이 필요합니다.
- Agent 상태 저장과 첫 동기화는 파일 1만 개(가짜 서버, macOS)로만 확인했습니다. Windows는 GitHub Actions에서 Agent 테스트와 실행 파일 빌드를 확인했고, 실제 장비 PC·네트워크 드라이브와 GUI 화면은 확인하지 않았습니다. 대시보드의 대량 파일 표시도 측정하지 않았습니다.
- Agent는 파일을 하나 보낼 때마다 상태 파일 전체를 다시 씁니다. 파일이 수만 개면 SQLite로 바꿔야 합니다.
- macOS에서만 확인했습니다. Windows 장비 PC는 별도 확인과 빌드가 필요합니다.
