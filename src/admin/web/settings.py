"""Admin console configuration, password hashing and TLS material handling.

The console keeps its own configuration in ``$AMR_ADMIN_DATA_DIR/admin.json``
(0600).  It never writes into the daemon config and never opens the daemon
SQLite database.  All helpers in this module fail closed and never put secret
material (password hashes, private keys) into error messages or public
dictionaries.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Optional, Union

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from .access import normalize_cidrs

__all__ = [
    "ADMIN_JSON",
    "DEFAULT_ALLOW_CIDRS",
    "DEFAULT_DATA_DIR",
    "DEFAULT_SESSION_TTL_SECONDS",
    "AdminSettings",
    "AdminSettingsError",
    "AccessSettings",
    "AuthSettings",
    "CertificateMaterial",
    "CertificateValidationError",
    "TLSSettings",
    "atomic_write_bytes",
    "atomic_write_json",
    "atomic_write_text",
    "certificate_info",
    "certificate_info_from_file",
    "check_password",
    "hash_password",
    "inspect_certificate",
    "inspect_cert",
    "load_certificate_chain",
    "load_private_key",
    "load_settings",
    "normalize_cidrs",
    "parse_bool",
    "read_bootstrap_password",
    "save_settings",
    "validate_cert",
    "validate_certificate",
    "validate_certificate_material",
    "verify_password",
    "write_tls_material",
]

ADMIN_JSON = "admin.json"
DEFAULT_DATA_DIR = "data/amr-admin"
DEFAULT_SESSION_TTL_SECONDS = 43_200  # 12 hours
DEFAULT_ALLOW_CIDRS = ("127.0.0.1/32", "::1/128")

# scrypt parameters: N=2**14 keeps a login verification well below 100 ms on
# current hardware while requiring ~16 MiB per attempt.
SCRYPT_N = 2**14
SCRYPT_R = 8
SCRYPT_P = 1
SCRYPT_DKLEN = 32
SCRYPT_SALT_BYTES = 16
SCRYPT_MAXMEM = 64 * 1024 * 1024
SCRYPT_SCHEME = "scrypt"

_TRUE_VALUES = {"1", "true", "yes", "on"}


class AdminSettingsError(ValueError):
    """Invalid admin configuration or configuration file."""


class CertificateValidationError(AdminSettingsError):
    """PEM certificate/key material is invalid or unusable."""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def parse_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in _TRUE_VALUES


def _default_data_dir() -> Path:
    raw = os.environ.get("AMR_ADMIN_DATA_DIR") or DEFAULT_DATA_DIR
    return Path(raw).expanduser().absolute()


def _as_private_dir(path: Path) -> Path:
    """Create/verify a 0700 admin data directory."""
    path = Path(path)
    try:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        raise AdminSettingsError(f"cannot create admin data directory: {exc}") from None
    if not path.is_dir():
        raise AdminSettingsError("admin data path is not a directory")
    try:
        info = path.stat()
        if info.st_uid != os.getuid():
            raise AdminSettingsError(
                "admin data directory must be owned by the current user"
            )
        if path.resolve() == Path("/"):
            raise AdminSettingsError("refusing to use the filesystem root as admin data")
        os.chmod(path, 0o700)
    except AdminSettingsError:
        raise
    except OSError as exc:
        raise AdminSettingsError(f"cannot secure admin data directory: {exc}") from None
    return path


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_bytes(path: Union[str, os.PathLike], data: bytes, mode: int = 0o600) -> None:
    """Atomically replace ``path`` with ``data`` using a 0600 temp file."""
    target = Path(path)
    try:
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        raise AdminSettingsError(f"cannot create parent directory: {exc}") from None
    fd = -1
    tmp_path: Optional[Path] = None
    try:
        fd, raw_tmp = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
        )
        tmp_path = Path(raw_tmp)
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
        try:
            os.chmod(target, mode)
        except OSError:
            pass
        _fsync_directory(target.parent)
    except OSError:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def atomic_write_text(
    path: Union[str, os.PathLike],
    text: str,
    mode: int = 0o600,
    encoding: str = "utf-8",
) -> None:
    atomic_write_bytes(path, text.encode(encoding), mode=mode)


def atomic_write_json(
    path: Union[str, os.PathLike], payload: Any, mode: int = 0o600
) -> None:
    rendered = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    atomic_write_text(path, rendered, mode=mode)


# ---------------------------------------------------------------------------
# Password hashing
# ---------------------------------------------------------------------------


def _b64encode(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _b64decode(value: str) -> bytes:
    return base64.b64decode(value.encode("ascii"), validate=True)


def hash_password(
    password: str,
    *,
    n: int = SCRYPT_N,
    r: int = SCRYPT_R,
    p: int = SCRYPT_P,
    salt: Optional[bytes] = None,
) -> str:
    """Return ``scrypt$N$r$p$salt_b64$hash_b64`` for a plaintext password."""
    if not isinstance(password, str) or not password:
        raise ValueError("password must be a non-empty string")
    if any(
        isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in (n, r, p)
    ):
        raise ValueError("invalid scrypt parameters")
    salt = secrets.token_bytes(SCRYPT_SALT_BYTES) if salt is None else bytes(salt)
    if not salt:
        raise ValueError("scrypt salt must not be empty")
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=n,
        r=r,
        p=p,
        dklen=SCRYPT_DKLEN,
        maxmem=SCRYPT_MAXMEM,
    )
    return f"{SCRYPT_SCHEME}${n}${r}${p}${_b64encode(salt)}${_b64encode(digest)}"


def _parse_password_hash(encoded: str) -> Optional[tuple[int, int, int, bytes, bytes]]:
    if not isinstance(encoded, str):
        return None
    parts = encoded.split("$")
    if len(parts) != 6 or parts[0] != SCRYPT_SCHEME:
        return None
    try:
        n, r, p = (int(parts[1]), int(parts[2]), int(parts[3]))
    except (TypeError, ValueError):
        return None
    # Bound parameters read from disk so a corrupted/hostile admin.json cannot
    # turn a login into an unbounded memory or CPU allocation.
    if not (2**10 <= n <= 2**20) or not (1 <= r <= 64) or not (1 <= p <= 16):
        return None
    if n & (n - 1):
        return None
    try:
        salt = _b64decode(parts[4])
        expected = _b64decode(parts[5])
    except (ValueError, TypeError):
        return None
    if not (8 <= len(salt) <= 64) or not (16 <= len(expected) <= 128):
        return None
    return n, r, p, salt, expected


def verify_password(password: str, encoded: str) -> bool:
    """Constant-time password verification.

    Invalid or empty stored hashes return ``False``; verification never raises
    for malformed input.
    """
    if not isinstance(password, str) or not password or not isinstance(encoded, str):
        return False
    # Accept the (encoded, password) order too; a real hash always starts with
    # the scheme prefix, so this is unambiguous.
    if encoded.startswith(f"{SCRYPT_SCHEME}$") and not password.startswith(
        f"{SCRYPT_SCHEME}$"
    ):
        pass
    elif password.startswith(f"{SCRYPT_SCHEME}$"):
        password, encoded = encoded, password
    parsed = _parse_password_hash(encoded)
    if parsed is None:
        return False
    n, r, p, salt, expected = parsed
    try:
        actual = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=n,
            r=r,
            p=p,
            dklen=len(expected),
            maxmem=SCRYPT_MAXMEM,
        )
    except (ValueError, MemoryError):
        return False
    return hmac.compare_digest(actual, expected)


def check_password(encoded: str, password: str) -> bool:
    """Alias with (stored_hash, plaintext) argument order."""
    return verify_password(password, encoded)


def read_bootstrap_password(env: Mapping[str, str]) -> Optional[str]:
    """Read the first-start password from the environment (never from disk state)."""
    direct = env.get("AMR_ADMIN_PASSWORD")
    if direct is not None:
        password = direct.rstrip("\r\n")
        if not password:
            raise AdminSettingsError("AMR_ADMIN_PASSWORD is empty")
        return password

    password_file = env.get("AMR_ADMIN_PASSWORD_FILE")
    if not password_file:
        return None
    try:
        password = Path(password_file).read_text(encoding="utf-8").rstrip("\r\n")
    except OSError:
        raise AdminSettingsError("AMR_ADMIN_PASSWORD_FILE could not be read") from None
    if not password:
        raise AdminSettingsError("AMR_ADMIN_PASSWORD_FILE is empty")
    return password


# ---------------------------------------------------------------------------
# Settings model
# ---------------------------------------------------------------------------


@dataclass
class AuthSettings:
    password_hash: str = field(default="", repr=False)
    session_ttl_seconds: int = DEFAULT_SESSION_TTL_SECONDS

    def __post_init__(self) -> None:
        if not isinstance(self.password_hash, str):
            raise AdminSettingsError("auth.password_hash must be a string")
        if (
            isinstance(self.session_ttl_seconds, bool)
            or not isinstance(self.session_ttl_seconds, int)
            or self.session_ttl_seconds <= 0
        ):
            raise AdminSettingsError("auth.session_ttl_seconds must be a positive integer")

    @property
    def password_set(self) -> bool:
        return bool(self.password_hash)

    def to_dict(self) -> dict[str, Any]:
        return {
            "password_hash": self.password_hash,
            "session_ttl_seconds": self.session_ttl_seconds,
        }

    def public_dict(self) -> dict[str, Any]:
        return {
            "password_set": self.password_set,
            "session_ttl_seconds": self.session_ttl_seconds,
        }


@dataclass
class TLSSettings:
    enabled: bool = False
    cert_file: str = ""
    key_file: str = ""
    client_ca_file: str = ""
    require_client_cert: bool = False

    def __post_init__(self) -> None:
        for name in ("cert_file", "key_file", "client_ca_file"):
            if not isinstance(getattr(self, name), str):
                raise AdminSettingsError(f"tls.{name} must be a string")
        self.enabled = parse_bool(self.enabled)
        self.require_client_cert = parse_bool(self.require_client_cert)

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "cert_file": self.cert_file,
            "key_file": self.key_file,
            "client_ca_file": self.client_ca_file,
            "require_client_cert": self.require_client_cert,
        }

    def public_dict(self, configured: bool) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "cert_file": self.cert_file,
            "key_file": self.key_file,
            "client_ca_file": self.client_ca_file,
            "require_client_cert": self.require_client_cert,
            "configured": configured,
        }


@dataclass
class AccessSettings:
    allow_cidrs: list[str] = field(default_factory=lambda: list(DEFAULT_ALLOW_CIDRS))
    deny_cidrs: list[str] = field(default_factory=list)
    trusted_proxies: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        try:
            self.allow_cidrs = normalize_cidrs(self.allow_cidrs)
            self.deny_cidrs = normalize_cidrs(self.deny_cidrs)
            self.trusted_proxies = normalize_cidrs(self.trusted_proxies)
        except (ValueError, TypeError):
            raise AdminSettingsError("invalid CIDR in access settings") from None

    def to_dict(self) -> dict[str, Any]:
        return {
            "allow_cidrs": normalize_cidrs(self.allow_cidrs),
            "deny_cidrs": normalize_cidrs(self.deny_cidrs),
            "trusted_proxies": normalize_cidrs(self.trusted_proxies),
        }


def _section(data: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    value = data.get(key, {})
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise AdminSettingsError(f"{key} must be an object")
    return value


@dataclass
class AdminSettings:
    version: int = 1
    auth: AuthSettings = field(default_factory=AuthSettings)
    tls: TLSSettings = field(default_factory=TLSSettings)
    access: AccessSettings = field(default_factory=AccessSettings)
    data_dir: Path = field(default_factory=_default_data_dir)

    def __post_init__(self) -> None:
        if isinstance(self.data_dir, (str, os.PathLike)):
            self.data_dir = Path(self.data_dir).expanduser().absolute()
        if not isinstance(self.data_dir, Path):
            raise AdminSettingsError("data_dir must be a filesystem path")
        if isinstance(self.version, bool) or not isinstance(self.version, int):
            raise AdminSettingsError("version must be an integer")
        if self.version != 1:
            raise AdminSettingsError(f"unsupported admin settings version: {self.version}")
        if not isinstance(self.auth, AuthSettings):
            raise AdminSettingsError("auth must be an AuthSettings instance")
        if not isinstance(self.tls, TLSSettings):
            raise AdminSettingsError("tls must be a TLSSettings instance")
        if not isinstance(self.access, AccessSettings):
            raise AdminSettingsError("access must be an AccessSettings instance")

    @property
    def path(self) -> Path:
        return self.data_dir / ADMIN_JSON

    @property
    def tls_dir(self) -> Path:
        return self.data_dir / "tls"

    @property
    def tls_configured(self) -> bool:
        cert = Path(self.tls.cert_file) if self.tls.cert_file else None
        key = Path(self.tls.key_file) if self.tls.key_file else None
        return bool(cert and key and cert.is_file() and key.is_file())

    def to_file_dict(self) -> dict[str, Any]:
        """Full on-disk representation (contains the password hash)."""
        return {
            "version": self.version,
            "auth": self.auth.to_dict(),
            "tls": self.tls.to_dict(),
            "access": self.access.to_dict(),
        }

    def public_dict(self) -> dict[str, Any]:
        """Safe representation for ``GET /api/settings``."""
        return {
            "version": self.version,
            "auth": self.auth.public_dict(),
            "tls": self.tls.public_dict(self.tls_configured),
            "access": self.access.to_dict(),
        }

    @classmethod
    def from_dict(
        cls, data: Mapping[str, Any], data_dir: Optional[Union[str, os.PathLike]] = None
    ) -> "AdminSettings":
        if not isinstance(data, Mapping):
            raise AdminSettingsError("admin.json must contain a JSON object")
        auth_data = _section(data, "auth")
        tls_data = _section(data, "tls")
        access_data = _section(data, "access")
        try:
            return cls(
                version=data.get("version", 1),
                auth=AuthSettings(
                    password_hash=auth_data.get("password_hash", ""),
                    session_ttl_seconds=auth_data.get(
                        "session_ttl_seconds", DEFAULT_SESSION_TTL_SECONDS
                    ),
                ),
                tls=TLSSettings(
                    enabled=tls_data.get("enabled", False),
                    cert_file=tls_data.get("cert_file", ""),
                    key_file=tls_data.get("key_file", ""),
                    client_ca_file=tls_data.get("client_ca_file", ""),
                    require_client_cert=tls_data.get("require_client_cert", False),
                ),
                access=AccessSettings(
                    allow_cidrs=access_data.get(
                        "allow_cidrs", list(DEFAULT_ALLOW_CIDRS)
                    ),
                    deny_cidrs=access_data.get("deny_cidrs", []),
                    trusted_proxies=access_data.get("trusted_proxies", []),
                ),
                data_dir=data_dir if data_dir is not None else _default_data_dir(),
            )
        except AdminSettingsError:
            raise
        except (TypeError, ValueError, AttributeError) as exc:
            raise AdminSettingsError(f"invalid admin.json: {exc}") from None

    def save(self) -> None:
        # Direct attribute mutation bypasses __post_init__; canonicalise the
        # live lists before serialising so admin.json never stores host bits.
        try:
            self.access.allow_cidrs = normalize_cidrs(self.access.allow_cidrs)
            self.access.deny_cidrs = normalize_cidrs(self.access.deny_cidrs)
            self.access.trusted_proxies = normalize_cidrs(self.access.trusted_proxies)
            AuthSettings(
                password_hash=self.auth.password_hash,
                session_ttl_seconds=self.auth.session_ttl_seconds,
            )
            TLSSettings(**self.tls.to_dict())
        except (ValueError, TypeError):
            raise AdminSettingsError("invalid admin settings") from None
        _as_private_dir(self.data_dir)
        atomic_write_json(self.path, self.to_file_dict(), mode=0o600)


def save_settings(settings: AdminSettings) -> None:
    settings.save()


def _apply_env_access(settings: AdminSettings, env: Mapping[str, str]) -> bool:
    """Seed access lists from env for first boot / default config only.

    The web UI and CLI write admin.json; once a custom list exists it must win
    over deployment defaults so a restart cannot silently re-open access.
    """
    if settings.access.allow_cidrs != list(DEFAULT_ALLOW_CIDRS):
        return False
    raw_allow = env.get("AMR_ADMIN_ALLOW_CIDRS")
    raw_deny = env.get("AMR_ADMIN_DENY_CIDRS")
    if not raw_allow and not raw_deny:
        return False
    changed = False
    if raw_allow:
        values = [item.strip() for item in raw_allow.split(",") if item.strip()]
        if values:
            settings.access.allow_cidrs = normalize_cidrs(values)
            changed = True
    if raw_deny:
        values = [item.strip() for item in raw_deny.split(",") if item.strip()]
        if values:
            settings.access.deny_cidrs = normalize_cidrs(values)
            changed = True
    return changed


def _apply_env_tls(settings: AdminSettings, env: Mapping[str, str]) -> bool:
    changed = False
    mapping = {
        "enabled": "AMR_ADMIN_TLS_ENABLED",
        "cert_file": "AMR_ADMIN_TLS_CERT_FILE",
        "key_file": "AMR_ADMIN_TLS_KEY_FILE",
        "client_ca_file": "AMR_ADMIN_TLS_CLIENT_CA_FILE",
        "require_client_cert": "AMR_ADMIN_TLS_REQUIRE_CLIENT_CERT",
    }
    for attr, env_name in mapping.items():
        if env_name not in env:
            continue
        raw = env.get(env_name)
        value: Any
        if attr in ("enabled", "require_client_cert"):
            value = parse_bool(raw)
        else:
            value = raw or ""
        if getattr(settings.tls, attr) != value:
            setattr(settings.tls, attr, value)
            changed = True
    return changed


def load_settings(
    data_dir: Optional[Union[str, os.PathLike]] = None,
    env: Optional[Mapping[str, str]] = None,
) -> AdminSettings:
    """Load (or bootstrap) ``admin.json``.

    Password bootstrap from ``AMR_ADMIN_PASSWORD`` / ``AMR_ADMIN_PASSWORD_FILE``
    only happens while no hash exists.  TLS environment values seed a new file
    (or a file that has no TLS material yet); once material is configured the
    file is authoritative so UI uploads survive a restart.
    """
    env_map: Mapping[str, str] = os.environ if env is None else env
    if data_dir is None:
        raw_dir = env_map.get("AMR_ADMIN_DATA_DIR") or DEFAULT_DATA_DIR
        directory = Path(raw_dir).expanduser().absolute()
    else:
        directory = Path(data_dir).expanduser().absolute()

    _as_private_dir(directory)
    path = directory / ADMIN_JSON
    changed = False

    if path.exists() or path.is_symlink():
        if path.is_symlink() or not path.is_file():
            raise AdminSettingsError("admin.json must be a regular file")
        try:
            os.chmod(path, 0o600)
        except OSError as exc:
            raise AdminSettingsError(f"cannot secure admin.json: {exc}") from None
        try:
            raw = path.read_text(encoding="utf-8")
        except OSError:
            raise AdminSettingsError("admin.json could not be read") from None
        try:
            decoded = json.loads(raw)
        except (ValueError, TypeError):
            raise AdminSettingsError("admin.json is not valid JSON") from None
        settings = AdminSettings.from_dict(decoded, data_dir=directory)
        # Seed TLS from environment only when the file has no TLS material.
        if not settings.tls.cert_file and not settings.tls.key_file:
            changed = _apply_env_tls(settings, env_map) or changed
        changed = _apply_env_access(settings, env_map) or changed
    else:
        settings = AdminSettings(data_dir=directory)
        changed = _apply_env_tls(settings, env_map) or changed
        changed = _apply_env_access(settings, env_map) or changed
        changed = True

    if not settings.auth.password_hash:
        bootstrap = read_bootstrap_password(env_map)
        if bootstrap:
            settings.auth.password_hash = hash_password(bootstrap)
            changed = True

    if changed:
        settings.save()
    return settings


# ---------------------------------------------------------------------------
# Certificates / TLS material
# ---------------------------------------------------------------------------


def _pem_bytes(pem: Union[str, bytes]) -> bytes:
    if isinstance(pem, bytes):
        data = pem
    elif isinstance(pem, str):
        data = pem.encode("utf-8")
    else:
        raise CertificateValidationError("PEM material must be text")
    if not data.strip():
        raise CertificateValidationError("PEM material is empty")
    return data


def _has_pem(value: Optional[Union[str, bytes]]) -> bool:
    if isinstance(value, bytes):
        return bool(value.strip())
    if isinstance(value, str):
        return bool(value.strip())
    return False


def load_certificate_chain(pem: Union[str, bytes]) -> list[x509.Certificate]:
    data = _pem_bytes(pem)
    if b"PRIVATE KEY" in data:
        raise CertificateValidationError("certificate field contains a private key")
    try:
        certificates = x509.load_pem_x509_certificates(data)
    except (ValueError, TypeError):
        raise CertificateValidationError("certificate could not be decoded") from None
    if not certificates:
        raise CertificateValidationError("no certificate found")
    return certificates


def load_private_key(pem: Union[str, bytes]) -> Any:
    data = _pem_bytes(pem)
    try:
        return serialization.load_pem_private_key(data, password=None)
    except TypeError:
        raise CertificateValidationError("private key must be unencrypted PEM") from None
    except (ValueError, OSError):
        raise CertificateValidationError("private key could not be decoded") from None


def _public_key_bytes(public_key: Any) -> bytes:
    return public_key.public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _cert_validity(cert: x509.Certificate) -> tuple[datetime, datetime]:
    not_before = getattr(cert, "not_valid_before_utc", None)
    not_after = getattr(cert, "not_valid_after_utc", None)
    if not_before is None:
        not_before = _aware_utc(cert.not_valid_before)
    if not_after is None:
        not_after = _aware_utc(cert.not_valid_after)
    return _aware_utc(not_before), _aware_utc(not_after)


def _san_values(cert: x509.Certificate) -> list[str]:
    try:
        extension = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName)
    except x509.ExtensionNotFound:
        return []
    values: list[str] = []
    san = extension.value
    for name in san.get_values_for_type(x509.DNSName):
        values.append(f"DNS:{name}")
    for name in san.get_values_for_type(x509.IPAddress):
        values.append(f"IP:{name}")
    for name in san.get_values_for_type(x509.RFC822Name):
        values.append(f"email:{name}")
    for name in san.get_values_for_type(x509.UniformResourceIdentifier):
        values.append(f"URI:{name}")
    return values


def certificate_info(cert: x509.Certificate) -> dict[str, Any]:
    """Return the public, JSON-safe inspection fields for one certificate."""
    not_before, not_after = _cert_validity(cert)
    now = datetime.now(timezone.utc)
    fingerprint = cert.fingerprint(hashes.SHA256())
    fingerprint_text = ":".join(f"{byte:02X}" for byte in fingerprint)
    return {
        "subject": cert.subject.rfc4514_string(),
        "issuer": cert.issuer.rfc4514_string(),
        "san": _san_values(cert),
        "not_before": not_before.isoformat(),
        "not_after": not_after.isoformat(),
        "fingerprint": fingerprint_text,
        "fingerprint_sha256": fingerprint_text,
        "serial_number": format(cert.serial_number, "X"),
        "is_expired": now > not_after,
    }


def inspect_certificate(cert_or_pem: Union[x509.Certificate, str, bytes]) -> dict[str, Any]:
    if isinstance(cert_or_pem, x509.Certificate):
        cert = cert_or_pem
    else:
        cert = load_certificate_chain(cert_or_pem)[0]
    return certificate_info(cert)


# Convenience alias used by callers that inspect a PEM blob.
inspect_cert = inspect_certificate


def certificate_info_from_file(path: Union[str, os.PathLike]) -> dict[str, Any]:
    try:
        data = Path(path).read_bytes()
    except OSError:
        raise CertificateValidationError("certificate file could not be read") from None
    return inspect_certificate(data)


@dataclass(frozen=True)
class CertificateMaterial:
    certificate: x509.Certificate
    certificates: tuple[x509.Certificate, ...]
    private_key: Any = field(repr=False)
    client_ca_certificates: tuple[x509.Certificate, ...]
    require_client_cert: bool

    @property
    def info(self) -> dict[str, Any]:
        return certificate_info(self.certificate)


def validate_certificate_material(
    cert_pem: Union[str, bytes],
    key_pem: Union[str, bytes],
    client_ca_pem: Optional[Union[str, bytes]] = None,
    require_client_cert: bool = False,
) -> CertificateMaterial:
    """Validate a PEM certificate chain, matching private key and client CA."""
    certificates = load_certificate_chain(cert_pem)
    leaf = certificates[0]
    private_key = load_private_key(key_pem)

    cert_public = _public_key_bytes(leaf.public_key())
    key_public = _public_key_bytes(private_key.public_key())
    if not hmac.compare_digest(cert_public, key_public):
        raise CertificateValidationError(
            "certificate and private key do not match"
        )

    not_before, not_after = _cert_validity(leaf)
    now = datetime.now(timezone.utc)
    if now < not_before:
        raise CertificateValidationError("certificate is not valid yet")
    if now > not_after:
        raise CertificateValidationError("certificate has expired")

    client_ca_certificates: list[x509.Certificate] = []
    if _has_pem(client_ca_pem):
        client_ca_certificates = load_certificate_chain(client_ca_pem)

    if require_client_cert and not client_ca_certificates:
        raise CertificateValidationError(
            "client CA is required when client certificate authentication is enabled"
        )

    return CertificateMaterial(
        certificate=leaf,
        certificates=tuple(certificates),
        private_key=private_key,
        client_ca_certificates=tuple(client_ca_certificates),
        require_client_cert=parse_bool(require_client_cert),
    )


# Aliases for callers that prefer shorter names.
validate_certificate = validate_certificate_material
validate_cert = validate_certificate_material


def write_tls_material(
    data_dir: Union[str, os.PathLike],
    cert_pem: Union[str, bytes],
    key_pem: Union[str, bytes],
    client_ca_pem: Optional[Union[str, bytes]] = None,
) -> dict[str, str]:
    """Write validated TLS material under ``<data_dir>/tls`` with 0600 modes."""
    tls_dir = Path(data_dir) / "tls"
    _as_private_dir(tls_dir)
    cert_path = tls_dir / "server.crt"
    key_path = tls_dir / "server.key"
    atomic_write_text(cert_path, _pem_bytes(cert_pem).decode("utf-8"), mode=0o600)
    atomic_write_text(key_path, _pem_bytes(key_pem).decode("utf-8"), mode=0o600)
    result = {
        "cert_file": str(cert_path),
        "key_file": str(key_path),
        "client_ca_file": "",
    }
    if _has_pem(client_ca_pem):
        ca_path = tls_dir / "client-ca.crt"
        atomic_write_text(ca_path, _pem_bytes(client_ca_pem).decode("utf-8"), mode=0o600)
        result["client_ca_file"] = str(ca_path)
    return result
