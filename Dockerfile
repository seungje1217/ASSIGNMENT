FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY server/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server/ .
# Celery를 root로 돌리지 않는다. /data는 볼륨이 처음 만들어질 때 이 소유권을 물려받는다.
RUN useradd --system app && mkdir /data && chown app /data
USER app
