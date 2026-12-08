import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
SECRET_KEY = os.environ.get("DJANGO_SECRET_KEY", "local-demo-only-secret-key")
DEBUG = os.environ.get("DJANGO_DEBUG") == "1"
ALLOWED_HOSTS = os.environ.get("ALLOWED_HOSTS", "localhost,127.0.0.1,web,testserver").split(",")

INSTALLED_APPS = [
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "collector",
]
MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    # 대시보드는 기본 로그인 필수. Agent API만 login_not_required + HMAC 인증을 쓴다.
    "django.contrib.auth.middleware.LoginRequiredMiddleware",
]
ROOT_URLCONF = "collector.urls"
WSGI_APPLICATION = "config.wsgi.application"
TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
            ]
        },
    }
]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": os.environ.get("POSTGRES_HOST", "localhost"),
        "NAME": os.environ.get("POSTGRES_DB", "dataserver"),
        "USER": os.environ.get("POSTGRES_USER", "dataserver"),
        "PASSWORD": os.environ.get("POSTGRES_PASSWORD", "dataserver"),
    }
}
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
LANGUAGE_CODE = "ko-kr"
TIME_ZONE = "Asia/Seoul"
USE_TZ = True
LOGIN_URL = "login"
LOGIN_REDIRECT_URL = "/"

# 로그인 실패 횟수를 gunicorn 작업자들이 함께 보도록 파일 캐시를 쓴다.
CACHES = {"default": {"BACKEND": "django.core.cache.backends.filebased.FileBasedCache",
                      "LOCATION": os.environ.get("CACHE_DIR", "/tmp/dataserver-cache")}}

STORAGE_ROOT = Path(os.environ.get("STORAGE_ROOT", BASE_DIR / "data"))
# 요청 하나의 상한. 이보다 큰 파일은 Agent가 4MB 조각으로 나눠 보낸다.
DATA_UPLOAD_MAX_MEMORY_SIZE = 10 * 1024 * 1024
HMAC_MAX_SKEW_SECONDS = 300
AGENT_OFFLINE_AFTER_SECONDS = 15

CELERY_BROKER_URL = os.environ.get("CELERY_BROKER_URL", "amqp://guest:guest@localhost:5672//")
# 메시지 유실 방지: 처리 완료 후 ack, 워커가 죽으면 재전달, 브로커가 받았는지 publisher confirm
CELERY_TASK_ACKS_LATE = True
CELERY_TASK_REJECT_ON_WORKER_LOST = True
CELERY_WORKER_PREFETCH_MULTIPLIER = 1
CELERY_BROKER_TRANSPORT_OPTIONS = {"confirm_publish": True}
CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = True
CELERY_TASK_IGNORE_RESULT = True  # 처리 결과는 PostgreSQL에 직접 기록한다

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {"console": {"class": "logging.StreamHandler"}},
    "root": {"handlers": ["console"], "level": "INFO"},
}
