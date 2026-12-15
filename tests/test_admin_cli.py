"""CLI tests for the amr-admin web bootstrap/recovery commands."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.admin.cli import main
from src.admin.web.settings import load_settings, verify_password


def test_web_init_show_and_access(tmp_path: Path, capsys) -> None:
    data_dir = tmp_path / "admin"
    pw_file = tmp_path / "pw"
    pw_file.write_text("a-strong-password-123\n", encoding="utf-8")
    rc = main([
        "web", "init", "--data-dir", str(data_dir), "--password-file", str(pw_file),
        "--allow", "127.0.0.1/32", "--allow", "192.0.2.0/24",
    ])
    assert rc == 0
    settings = load_settings(data_dir, env={})
    assert verify_password("a-strong-password-123", settings.auth.password_hash)
    assert settings.access.allow_cidrs == ["127.0.0.1/32", "192.0.2.0/24"]
    assert "a-strong-password-123" not in capsys.readouterr().out

    rc = main(["web", "show", "--data-dir", str(data_dir)])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert "password_hash" not in json.dumps(payload)
    assert payload["auth"]["password_set"] is True


def test_web_access_and_passwd(tmp_path: Path, capsys) -> None:
    data_dir = tmp_path / "admin"
    pw_file = tmp_path / "pw"
    pw_file.write_text("initial-password-123\n", encoding="utf-8")
    assert main(["web", "init", "--data-dir", str(data_dir), "--password-file", str(pw_file)]) == 0
    assert main(["web", "access", "--data-dir", str(data_dir), "--deny", "198.51.100.0/24"]) == 0
    settings = load_settings(data_dir, env={})
    assert settings.access.deny_cidrs == ["198.51.100.0/24"]

    new_pw = tmp_path / "new-pw"
    new_pw.write_text("replacement-password-456\n", encoding="utf-8")
    assert main(["web", "passwd", "--data-dir", str(data_dir), "--password-file", str(new_pw)]) == 0
    settings = load_settings(data_dir, env={})
    assert verify_password("replacement-password-456", settings.auth.password_hash)
    assert not verify_password("initial-password-123", settings.auth.password_hash)


def test_web_init_rejects_short_password(tmp_path: Path, capsys) -> None:
    data_dir = tmp_path / "admin"
    pw_file = tmp_path / "pw"
    pw_file.write_text("short\n", encoding="utf-8")
    with pytest.raises(SystemExit) as exc:
        main(["web", "init", "--data-dir", str(data_dir), "--password-file", str(pw_file)])
    assert "至少" in str(exc.value)
