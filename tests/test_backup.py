import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

from src import backup


@pytest.fixture
def deployment(tmp_path):
    source = tmp_path / "install"
    for sub in ("config/runtime", "secrets", "data", "agents", "admin"):
        (source / sub).mkdir(parents=True)
    (source / "config/config.yaml").write_text(
        "qdrant:\n  url: http://source:6333\n  collections: [custom, crypto_standards]\n")
    (source / "config/runtime/overrides.json").write_text('{"qdrant":{"api_key":"private-key"}}')
    (source / "secrets/token").write_text("sensitive")
    (source / "agents/registry.json").write_text("{}")
    (source / "docker-compose.yml").write_text("services: {}")
    (source / ".env").write_text("AMR_VERSION=2.6.0")
    db = sqlite3.connect(source / "data/sessions.db")
    db.execute("pragma journal_mode=wal")
    db.execute("create table memories(memory_id text primary key)")
    db.execute("insert into memories values ('committed')")
    db.commit()
    db.execute("insert into memories values ('not-yet')")
    with patch.object(backup, "capture_index", autospec=True) as snapshot:
        def capture(client, name, dest):
            dest.write_bytes(name.encode())
            return 1
        snapshot.side_effect = capture
        yield source, tmp_path / "backups"
    db.close()


def test_backup_round_trip_without_uncommitted_rows(deployment, tmp_path):
    source, output = deployment
    bundle = backup.create(source, output)
    info = backup.verify(bundle)
    assert info["memories"] == 1 and info["collections"] == {"custom": 1, "crypto_standards": 1}
    assert "private-key" not in (bundle / "manifest.json").read_text()
    assert bundle.stat().st_mode & 0o077 == 0
    dest = tmp_path / "recovery"
    with patch.object(backup, "restore_index") as upload:
        backup.restore(bundle, dest, "http://new:6333", "new-key")
    upload.assert_called_once()
    assert (dest / "secrets/token").read_text() == "sensitive"
    assert (dest / "agents/registry.json").exists()
    assert "http://new:6333" in (dest / "config/config.yaml").read_text()
    assert "private-key" not in (dest / "config/runtime/overrides.json").read_text()
    assert (dest / "data/sessions.db").stat().st_mode & 0o077 == 0
    assert backup.verify(bundle) == info


def test_tamper_or_extra_file_blocks_restore_before_network(deployment, tmp_path):
    bundle = backup.create(*deployment)
    with patch.object(backup, "restore_index") as upload:
        extra = bundle / "unexpected"
        extra.write_text("extra")
        with pytest.raises(ValueError):
            backup.verify(bundle)
        extra.unlink()
        (bundle / "secrets/token").write_text("changed")
        with pytest.raises(ValueError):
            backup.restore(bundle, tmp_path / "fresh", "http://new:6333", "")
        upload.assert_not_called()
    assert not (tmp_path / "fresh").exists()


def test_restore_rejects_existing_directory_and_original_index(deployment, tmp_path):
    bundle = backup.create(*deployment)
    with pytest.raises(FileExistsError):
        backup.restore(bundle, deployment[0], "http://new:6333", "")
    with pytest.raises(ValueError):
        backup.restore(bundle, tmp_path / "clean", "http://source:6333/", "")


def test_failed_capture_keeps_previous_and_reports_failure(deployment):
    source, output = deployment
    good = backup.create(source, output, keep=1)
    with patch.object(backup, "capture_index", side_effect=RuntimeError("secret")):
        with pytest.raises(RuntimeError):
            backup.create(source, output, keep=1)
    assert backup.verify(good)
    assert backup.status(output / "status")["state"] == "failed"
    assert "secret" not in (output / "status/last.json").read_text()
    assert not list(output.glob(".partial-*"))


def test_rotation_preserves_unmanaged_files_and_symlinks_are_rejected(deployment):
    source, output = deployment
    first = backup.create(source, output)
    manual = output / "manual"
    manual.mkdir()
    last = backup.create(source, output, keep=1)
    assert not first.exists() and last.exists() and manual.exists()
    assert backup.status(output / "status")["state"] == "ok"
    (source / "config/link").symlink_to(source / "data")
    with pytest.raises(ValueError):
        backup.create(source, output)
    with pytest.raises(ValueError):
        backup.create(source, output, keep=0)


def test_restore_rejects_nonempty_index(monkeypatch, tmp_path):
    with patch("httpx.Client.get") as get, patch("httpx.Client.post") as post:
        get.return_value.json.return_value = {"result": {"collections": [{"name": "existing"}]}}
        with pytest.raises(ValueError):
            backup.restore_index(tmp_path, {"custom": 1}, "http://new", "")
        post.assert_not_called()


def test_stale_status_and_malformed_metadata(tmp_path):
    assert backup.status(tmp_path)["state"] == "missing"
    meta = tmp_path / "last.json"
    meta.write_text("bad")
    assert backup.status(tmp_path)["state"] == "invalid"
    meta.write_text(json.dumps({"state":"ok", "last_success":1, "interval":3600}))
    assert backup.status(tmp_path)["state"] == "overdue"


def test_concurrent_commit_abandons_inconsistent_primary(deployment, monkeypatch):
    source, output = deployment
    db = sqlite3.connect(source / "data/other.db")
    db.execute("create table memories(id)")
    original = backup.readonly
    monkeypatch.setattr(backup, "readonly", lambda p: original(
        source / "data/other.db" if p == source / backup.DATABASE else p))
    def commit_during_snapshot(client, name, dest):
        dest.write_bytes(b"demo")
        if name == "custom":
            with db:
                db.execute("insert into memories values (1)")
        return 1
    with patch.object(backup, "capture_index", side_effect=commit_during_snapshot):
        with pytest.raises(RuntimeError, match="Concurrent commits"):
            backup.create(source, output)
    db.close()
    assert not list(output.glob("amr-*"))


def test_restore_cannot_follow_snapshot_links(deployment, tmp_path):
    bundle = backup.create(*deployment)
    link = bundle / "index/custom.snapshot"
    link.rename(tmp_path / "outside")
    link.symlink_to(tmp_path / "outside")
    with pytest.raises(ValueError):
        backup.verify(bundle)


def test_worker_waits_for_sqlite_and_console_only_reads_status():
    import yaml
    services = yaml.safe_load(Path("deploy/docker/backup.compose.yml").read_text())["services"]
    worker = services["amr-backup"]
    assert worker["depends_on"]["amr-daemon"]["condition"] == "service_healthy"
    assert "./:/source:ro" in worker["volumes"]
    assert services["amr-admin"]["volumes"] == ["./backups/automated/status:/run/amr-backup:ro"]


def test_secret_created_during_snapshot_invalidates_backup(deployment):
    source, output = deployment
    def changed(client, name, dest):
        (source / "config/runtime/new-secret").write_text("new")
        dest.write_bytes(b"demo")
        return 1
    with patch.object(backup, "capture_index", side_effect=changed):
        with pytest.raises(RuntimeError):
            backup.create(source, output)
    assert not list(output.glob("amr-*"))
