#!/bin/sh
# 로컬 시험용 사설 인증서. 운영에서는 사내 CA가 발급한 인증서를 쓴다.
cd "$(dirname "$0")/.." && mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -keyout certs/server.key -out certs/server.crt \
  -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
chmod 644 certs/server.key  # 컨테이너의 비root 사용자가 읽을 수 있어야 한다(시험용)
