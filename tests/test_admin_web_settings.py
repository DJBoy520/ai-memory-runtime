"""Admin settings, password hashing and TLS material tests (no daemon/network)."""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from src.admin.web.access import normalize_cidrs, normalize_ip, normalize_network
from src.admin.web.settings import (
    AdminSettings,
    AdminSettingsError,
    AccessSettings,
    CertificateValidationError,
    atomic_write_text,
    certificate_info_from_file,
    hash_password,
    inspect_certificate,
    load_settings,
    read_bootstrap_password,
    validate_certificate_material,
    verify_password,
    write_tls_material,
)
from tests.admin_web_test_utils import (
    PASSWORD,
    default_san,
    make_ca,
    make_certificate,
    make_key,
    pem_certificate,
    pem_key,
)


def test_bootstrap_creates_private_config_and_defaults(tmp_path: Path) -> None:
    settings = load_settings(tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD})

    assert settings.path == tmp_path / "admin.json"
    assert settings.path.is_file()
    assert os.stat(settings.path).st_mode & 0o777 == 0o600
    assert os.stat(tmp_path).st_mode & 0o777 == 0o700
    assert settings.auth.session_ttl_seconds == 43200
    assert settings.access.allow_cidrs == ["127.0.0.1/32", "::1/128"]
    assert settings.access.deny_cidrs == []
    assert settings.access.trusted_proxies == []
    assert verify_password(PASSWORD, settings.auth.password_hash)
    assert settings.auth.password_hash.startswith("scrypt$")

    raw = json.loads(settings.path.read_text(encoding="utf-8"))
    assert raw["version"] == 1
    assert raw["auth"]["password_hash"] == settings.auth.password_hash
    assert raw["tls"]["enabled"] is False


def test_password_hash_is_salted_and_verification_is_strict() -> None:
    first = hash_password("a" * 16)
    second = hash_password("a" * 16)
    assert first != second
    assert verify_password("a" * 16, first)
    assert not verify_password("b" * 16, first)
    assert not verify_password("", first)
    assert not verify_password("a" * 16, "")
    assert not verify_password("a" * 16, "not-a-hash")
    assert not verify_password("a" * 16, "scrypt$16384$8$1$bad$bad")
    with pytest.raises(ValueError):
        hash_password("")


def test_bootstrap_from_password_file_strips_trailing_newline(tmp_path: Path) -> None:
    password_file = tmp_path / "password"
    password_file.write_text(PASSWORD + "\n", encoding="utf-8")
    settings = load_settings(
        tmp_path, env={"AMR_ADMIN_PASSWORD_FILE": str(password_file)}
    )
    assert verify_password(PASSWORD, settings.auth.password_hash)


def test_missing_password_file_fails_closed(tmp_path: Path) -> None:
    with pytest.raises(AdminSettingsError):
        load_settings(
            tmp_path, env={"AMR_ADMIN_PASSWORD_FILE": str(tmp_path / "missing")}
        )


def test_existing_hash_is_not_overwritten_by_environment(tmp_path: Path) -> None:
    first = load_settings(tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD})
    second = load_settings(
        tmp_path, env={"AMR_ADMIN_PASSWORD": "a totally different password"}
    )
    assert second.auth.password_hash == first.auth.password_hash
    assert verify_password(PASSWORD, second.auth.password_hash)


def test_save_roundtrip_and_atomic_file_mode(tmp_path: Path) -> None:
    settings = load_settings(tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD})
    settings.access.allow_cidrs = ["192.168.30.7/24", "::1/128"]
    settings.access.deny_cidrs = ["192.168.30.7/32"]
    settings.access.trusted_proxies = ["127.0.0.1/32"]
    settings.auth.session_ttl_seconds = 600
    settings.save()

    reloaded = load_settings(tmp_path, env={})
    assert reloaded.access.allow_cidrs == ["192.168.30.0/24", "::1/128"]
    assert reloaded.access.deny_cidrs == ["192.168.30.7/32"]
    assert reloaded.access.trusted_proxies == ["127.0.0.1/32"]
    assert reloaded.auth.session_ttl_seconds == 600
    assert os.stat(reloaded.path).st_mode & 0o777 == 0o600

    atomic_write_text(tmp_path / "probe.txt", "probe")
    assert os.stat(tmp_path / "probe.txt").st_mode & 0o777 == 0o600
    assert (tmp_path / "probe.txt").read_text(encoding="utf-8") == "probe"


def test_invalid_settings_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(AdminSettingsError):
        AdminSettings.from_dict({"version": 2})
    with pytest.raises(AdminSettingsError):
        AdminSettings.from_dict({"version": 1, "auth": {"session_ttl_seconds": 0}})
    with pytest.raises(AdminSettingsError):
        AccessSettings(allow_cidrs=["not-a-network"])
    with pytest.raises(ValueError):
        normalize_cidrs(["300.1.1.1/32"])
    with pytest.raises(AdminSettingsError):
        read_bootstrap_password({"AMR_ADMIN_PASSWORD": ""})

    (tmp_path / "admin.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(AdminSettingsError):
        load_settings(tmp_path, env={})


def test_public_settings_never_include_password_hash_or_key_material(
    tmp_path: Path,
) -> None:
    settings = load_settings(tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD})
    public = settings.public_dict()
    rendered = json.dumps(public)
    assert "password_hash" not in rendered
    assert settings.auth.password_hash not in rendered
    assert "PRIVATE KEY" not in rendered
    assert public["auth"]["password_set"] is True
    assert public["auth"]["session_ttl_seconds"] == 43200
    assert public["tls"]["configured"] is False


def test_cidr_and_ip_normalization() -> None:
    assert str(normalize_ip("::ffff:127.0.0.1")) == "127.0.0.1"
    assert str(normalize_ip("[::1]")) == "::1"
    assert str(normalize_network("192.168.1.99/24")) == "192.168.1.0/24"
    assert str(normalize_network("::ffff:192.168.1.99/120")) == "192.168.1.0/24"
    assert normalize_cidrs(["::ffff:127.0.0.1/128", "127.0.0.1/32"]) == [
        "127.0.0.1/32"
    ]


def test_certificate_inspection_and_validation() -> None:
    ca_key, ca_cert = make_ca()
    server_key = make_key()
    server_cert = make_certificate(
        server_key,
        issuer_key=ca_key,
        issuer_certificate=ca_cert,
        san=default_san(),
    )

    material = validate_certificate_material(
        pem_certificate(server_cert), pem_key(server_key)
    )
    info = material.info
    assert info["subject"] == "CN=amr.local"
    assert info["issuer"] == "CN=AMR Test CA"
    assert "DNS:localhost" in info["san"]
    assert "IP:127.0.0.1" in info["san"]
    assert info["not_before"] < info["not_after"]
    assert len(info["fingerprint_sha256"].split(":")) == 32
    assert info["is_expired"] is False
    assert "PRIVATE KEY" not in json.dumps(info)

    inspected = inspect_certificate(server_cert)
    assert inspected == info


def test_certificate_key_mismatch_expiry_and_client_ca(tmp_path: Path) -> None:
    server_key = make_key()
    server_cert = make_certificate(server_key, san=default_san())
    other_key = make_key()
    _, ca_cert = make_ca()

    cert_pem = pem_certificate(server_cert)
    with pytest.raises(CertificateValidationError):
        validate_certificate_material(cert_pem, pem_key(other_key))

    expired_cert = make_certificate(
        server_key,
        not_before=datetime.now(timezone.utc) - timedelta(days=3),
        not_after=datetime.now(timezone.utc) - timedelta(days=1),
    )
    with pytest.raises(CertificateValidationError):
        validate_certificate_material(pem_certificate(expired_cert), pem_key(server_key))

    with pytest.raises(CertificateValidationError):
        validate_certificate_material(
            cert_pem, pem_key(server_key), require_client_cert=True
        )

    with pytest.raises(CertificateValidationError):
        validate_certificate_material(
            cert_pem, pem_key(server_key), client_ca_pem="not a certificate"
        )

    material = validate_certificate_material(
        cert_pem,
        pem_key(server_key),
        client_ca_pem=pem_certificate(ca_cert),
        require_client_cert=True,
    )
    assert len(material.client_ca_certificates) == 1


def test_write_tls_material_is_0600_and_roundtrips(tmp_path: Path) -> None:
    server_key = make_key()
    server_cert = make_certificate(server_key, san=default_san())
    paths = write_tls_material(
        tmp_path,
        pem_certificate(server_cert),
        pem_key(server_key),
        pem_certificate(make_ca()[1]),
    )
    for key in ("cert_file", "key_file", "client_ca_file"):
        path = Path(paths[key])
        assert path.is_file()
        assert os.stat(path).st_mode & 0o777 == 0o600
    info = certificate_info_from_file(paths["cert_file"])
    assert info["subject"] == "CN=amr.local"
    assert "PRIVATE KEY" in Path(paths["key_file"]).read_text(encoding="utf-8")
