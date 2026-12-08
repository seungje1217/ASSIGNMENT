"""장비 키는 HMAC 검증에 원본이 필요해 해시할 수 없다. 대신 SECRET_KEY에서 만든 키로 암호화해 저장한다."""

import base64
import hashlib

from cryptography.fernet import Fernet, InvalidToken
from django.conf import settings
from django.db import models


def _fernet():
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(settings.SECRET_KEY.encode()).digest()))


class EncryptedTextField(models.TextField):
    def get_prep_value(self, value):
        return _fernet().encrypt(value.encode()).decode() if value else value

    def from_db_value(self, value, expression, connection):
        try:
            return _fernet().decrypt(value.encode()).decode() if value else value
        except InvalidToken:
            return value  # 암호화 전에 저장된 값: setup_demo가 다시 저장하면 암호화된다
