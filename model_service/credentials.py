"""工作区模型凭据只在服务端解密，存量明文在下次保存时转换。"""

from cryptography.fernet import Fernet, InvalidToken

from core.config import settings
from core.errors import AgentException

_PREFIX = "fernet:v1:"


def _cipher() -> Fernet:
    secret = settings.model_encryption_key
    if not secret or not secret.get_secret_value():
        raise AgentException.message("未配置工作区模型加密密钥", status_code=503)
    try:
        return Fernet(secret.get_secret_value().encode("ascii"))
    except (ValueError, UnicodeError) as exc:
        raise AgentException.message("工作区模型加密密钥格式无效", status_code=503) from exc


def encrypt_key(value: str) -> str:
    if not value:
        return ""
    return _PREFIX + _cipher().encrypt(value.encode()).decode("ascii")


def decrypt_key(value: str) -> str:
    if not value.startswith(_PREFIX):
        return value
    try:
        return _cipher().decrypt(value[len(_PREFIX):].encode()).decode()
    except (InvalidToken, UnicodeError) as exc:
        raise AgentException.message("模型密钥无法解密，请检查工作区模型加密配置", status_code=503) from exc
