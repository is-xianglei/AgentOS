"""密码哈希与存量格式兼容。"""

import hashlib
import hmac
import secrets

_ALGORITHM = "pbkdf2_sha256"
_ITERATIONS = 600_000
_SALT_BYTES = 16


def hash_password(password: str) -> str:
    """使用 PBKDF2-HMAC-SHA256 保存带随机盐的密码哈希。"""
    salt = secrets.token_bytes(_SALT_BYTES)
    digest = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        _ITERATIONS,
    )
    return f"{_ALGORITHM}${_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password: str, encoded_hash: str) -> bool:
    """验证当前 PBKDF2 格式，并兼容登录成功后会升级的历史 MD5 哈希。"""
    parts = encoded_hash.split("$")
    if len(parts) == 4 and parts[0] == _ALGORITHM:
        try:
            iterations = int(parts[1])
            salt = bytes.fromhex(parts[2])
            expected_digest = bytes.fromhex(parts[3])
        except ValueError:
            return False
        actual_digest = hashlib.pbkdf2_hmac(
            "sha256",
            password.encode("utf-8"),
            salt,
            iterations,
        )
        return hmac.compare_digest(actual_digest, expected_digest)

    if len(encoded_hash) == 32:
        legacy_digest = hashlib.md5(password.encode("utf-8")).hexdigest()
        return hmac.compare_digest(legacy_digest, encoded_hash)
    return False


def needs_password_rehash(encoded_hash: str) -> bool:
    """判断密码是否使用需要升级的历史哈希格式。"""
    return not encoded_hash.startswith(f"{_ALGORITHM}$")
