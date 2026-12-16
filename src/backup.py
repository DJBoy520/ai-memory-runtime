"""Online backup and isolated restore for the AMR Docker deployment layout."""
import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

import httpx
import yaml

DATABASE = "data/sessions.db"
DIRECTORIES = ("agents", "admin", "config", "secrets", "tokens")
FILES = (".env", "docker-compose.yml", "backup.compose.yml")
BUNDLE = re.compile(r"amr-\d{8}T\d{6}Z-[a-f0-9]{12}")
INTERVAL = 86400


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        json.dump(value, f, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def inventory(root):
    hashes = {}
    for path in root.rglob("*"):
        if path.is_symlink() or not (path.is_dir() or path.is_file()):
            raise ValueError("Unexpected file type")
        name = path.relative_to(root).as_posix()
        if path.is_file() and name != "manifest.json":
            hashes[name] = digest(path)
    return hashes


def index_config(root):
    cfg = yaml.safe_load((root / "config/config.yaml").read_text())["qdrant"]
    overrides = root / "config/runtime/overrides.json"
    if overrides.exists():
        cfg.update(json.loads(overrides.read_text()).get("qdrant", {}))
    names = cfg.get("collections", ["ai_memory", "crypto_standards", "project_docs"])
    if not names or not isinstance(names, list) or not all(
            re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", n) for n in names):
        raise ValueError("Invalid collection list")
    return cfg["url"].rstrip("/"), cfg.get("api_key"), list(dict.fromkeys(names))


def connect(url, key):
    return httpx.Client(base_url=url, headers={"api-key": key} if key else {},
                        trust_env=False, timeout=600)


def point_count(client, name):
    r = client.post(f"/collections/{name}/points/count", json={"exact": True})
    r.raise_for_status()
    return r.json()["result"]["count"]


def capture_index(client, name, dest):
    """Download a native snapshot, then remove only the temporary server copy."""
    endpoint = f"/collections/{name}/snapshots"
    existing = client.get(endpoint)
    existing.raise_for_status()
    known = {s["name"] for s in existing.json()["result"]}
    count = point_count(client, name)
    response = client.post(endpoint, params={"wait": "true"})
    response.raise_for_status()
    info = response.json()["result"]
    snapshot = info["name"]
    if snapshot in known or not snapshot.endswith(".snapshot") or "/" in snapshot:
        raise ValueError("Unexpected snapshot name")
    remote = endpoint + "/" + quote(snapshot, safe="")
    try:
        with client.stream("GET", remote) as download, dest.open("xb") as f:
            download.raise_for_status()
            for chunk in download.iter_bytes(1024 * 1024):
                f.write(chunk)
        if not dest.stat().st_size or dest.stat().st_size != info["size"]:
            raise ValueError("Snapshot size mismatch")
        if info.get("checksum") and digest(dest) != info["checksum"]:
            raise ValueError("Snapshot checksum mismatch")
        if point_count(client, name) != count:
            raise ValueError("Collection changed during backup")
        return count
    finally:
        client.delete(remote, params={"wait": "true"}).raise_for_status()


def readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=20)


def check_db(path):
    with closing(readonly(path)) as db:
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError("SQLite integrity check failed")
        return db.execute("SELECT count(*) FROM memories").fetchone()[0]


def verify(bundle):
    if bundle.is_symlink() or (bundle / "manifest.json").is_symlink():
        raise ValueError("Refusing symlink")
    info = json.loads((bundle / "manifest.json").read_text())
    if info.get("format") != 1 or inventory(bundle) != info["sha256"]:
        raise ValueError("Backup file set or SHA-256 mismatch")
    names = index_config(bundle)[2]
    if set(names) != set(info["collections"]) or any(
            not (bundle / "index" / (name + ".snapshot")).is_file() for name in names):
        raise ValueError("Incomplete collection backup")
    if check_db(bundle / DATABASE) != info["memories"]:
        raise ValueError("SQLite count mismatch")
    return info


def deployment_paths(source):
    for key in (*DIRECTORIES, *FILES):
        base = source / key
        if base.is_symlink():
            raise ValueError("Refusing symlink")
        if not base.exists():
            continue
        paths = [base, *base.rglob("*")] if base.is_dir() else [base]
        for path in paths:
            if path.is_symlink() or not (path.is_dir() or path.is_file()):
                raise ValueError("Unexpected deployment file type")
            if path.is_dir() or not path.name.endswith(".lock"):
                yield path.relative_to(source)


def copy_deployment(source, target):
    for name in deployment_paths(source):
        path, dest = source / name, target / name
        if path.is_dir():
            dest.mkdir(mode=0o700, parents=True, exist_ok=True)
        else:
            shutil.copyfile(path, dest)
            dest.chmod(0o600)
    for key in ("docker-compose.yml", "config/config.yaml"):
        if not (target / key).is_file():
            raise ValueError("Deployment incomplete")


def capture(source, stage):
    copy_deployment(source, stage)
    url, key, names = index_config(stage)
    (stage / "index").mkdir(mode=0o700)
    (stage / "data").mkdir(mode=0o700)
    counts = {}
    with connect(url, key) as client:
        # Independent document collections can be large. Keep them outside the SQLite window.
        for name in names[1:]:
            counts[name] = capture_index(client, name, stage / "index" / (name + ".snapshot"))
        primary = names[0]
        with closing(readonly(source / DATABASE)) as db:
            before = db.execute("PRAGMA data_version").fetchone()
            counts[primary] = capture_index(client, primary, stage / "index" / (primary + ".snapshot"))
            with closing(sqlite3.connect(stage / DATABASE)) as out:
                db.backup(out, pages=256)
                out.execute("PRAGMA journal_mode=DELETE")
            if db.execute("PRAGMA data_version").fetchone() != before:
                raise RuntimeError("Concurrent commits during primary snapshot, retry later")
    (stage / DATABASE).chmod(0o600)
    staged = set(deployment_paths(stage))
    if staged != set(deployment_paths(source)) or any(
            digest(stage / name) != digest(source / name) for name in staged if (stage / name).is_file()):
        raise RuntimeError("Configuration changed during backup")
    info = {"format": 1, "created": time.time_ns(), "collections": counts,
            "memories": check_db(stage / DATABASE), "sha256": inventory(stage)}
    write_json(stage / "manifest.json", info)
    verify(stage)
    return info


def status(folder):
    """Only expose aggregate fields to the web console."""
    try:
        raw = json.loads((folder / "last.json").read_text())
        state = raw["state"]
        if state not in ("ok", "failed"):
            raise ValueError
        last = int(raw.get("last_success", 0))
        if state == "ok" and time.time() - last > int(raw["interval"]) + 3600:
            state = "overdue"
        return {"state": state, "last_success": last, "memories": int(raw.get("memories", 0)),
                "collections": int(raw.get("collections", 0))}
    except FileNotFoundError:
        return {"state": "missing"}
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
        return {"state": "invalid"}


def create(source, output, keep=7, interval=INTERVAL):
    if keep < 1 or interval < 1:
        raise ValueError("Retention and interval must be positive")
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (output / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = output / "status"
        try:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            bundle = output / f"amr-{stamp}-{uuid.uuid4().hex[:12]}"
            with tempfile.TemporaryDirectory(prefix=".partial-", dir=output) as directory:
                stage = Path(directory) / "bundle"
                stage.mkdir(mode=0o700)
                info = capture(source, stage)
                stage.rename(bundle)
            write_json(state / "last.json", {"state": "ok", "last_success": int(time.time()),
                       "memories": info["memories"], "collections": len(info["collections"]),
                       "interval": interval})
            prior = [p for p in output.iterdir() if p != bundle and BUNDLE.fullmatch(p.name)
                     and not p.is_symlink() and (p / "manifest.json").is_file()]
            for old in sorted(prior, key=lambda p: p.stat().st_mtime_ns, reverse=True)[keep-1:]:
                shutil.rmtree(old)
            return bundle
        except Exception:
            write_json(state / "last.json", {**status(state), "state": "failed", "interval": interval})
            raise


def restore_index(bundle, counts, url, key):
    with connect(url, key) as client:
        response = client.get("/collections")
        response.raise_for_status()
        if response.json()["result"]["collections"]:
            raise ValueError("Restore requires a new, empty Qdrant instance")
        for name, expected in counts.items():
            with (bundle / "index" / (name + ".snapshot")).open("rb") as data:
                upload = client.post(f"/collections/{name}/snapshots/upload",
                                     params={"priority": "snapshot", "wait": "true"},
                                     files={"snapshot": (name + ".snapshot", data)})
                upload.raise_for_status()
            if point_count(client, name) != expected:
                raise ValueError("Restored point count mismatch")


def restore(bundle, dest, url, key):
    if dest.exists() or dest.is_symlink():
        raise FileExistsError("Choose a new restore directory")
    info = verify(bundle)
    if not url or url.rstrip("/") == index_config(bundle)[0]:
        raise ValueError("Choose an isolated recovery endpoint")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        stage = Path(temp) / "restore"
        stage.mkdir(mode=0o700)
        copy_deployment(bundle, stage)
        (stage / "data").mkdir(mode=0o700)
        shutil.copyfile(bundle / DATABASE, stage / DATABASE)
        (stage / DATABASE).chmod(0o600)
        if check_db(stage / DATABASE) != info["memories"]:
            raise ValueError("Restored database mismatch")
        config = stage / "config/config.yaml"
        cfg = yaml.safe_load(config.read_text())
        cfg["qdrant"].update(url=url, api_key=key)
        config.write_text(yaml.safe_dump(cfg, allow_unicode=True))
        overrides = stage / "config/runtime/overrides.json"
        if overrides.exists():
            obj = json.loads(overrides.read_text())
            for k in ("url", "api_key"):
                obj.get("qdrant", {}).pop(k, None)
            write_json(overrides, obj)
        restore_index(bundle, info["collections"], url, key)
        stage.rename(dest)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("create", "schedule"):
        cmd = commands.add_parser(action)
        cmd.add_argument("--source", type=Path, default=Path("/source"))
        cmd.add_argument("--output", type=Path, default=Path("/backups"))
        cmd.add_argument("--keep", type=int, default=7)
        cmd.add_argument("--interval", type=int, default=INTERVAL)
    for action in ("verify", "restore"):
        cmd = commands.add_parser(action)
        cmd.add_argument("bundle", type=Path)
        if action == "restore":
            cmd.add_argument("--to", type=Path, required=True)
            cmd.add_argument("--url", required=True)
    args = parser.parse_args()
    if args.action == "verify":
        info = verify(args.bundle)
        print("verified", info["memories"], "memories", len(info["collections"]), "collections")
    elif args.action == "restore":
        restore(args.bundle, args.to, args.url, os.getenv("AMR_RESTORE_API_KEY", ""))
        print("restored", args.to)
    elif args.action == "create":
        print(create(args.source, args.output, args.keep, args.interval))
    else:
        if args.interval < 60 or args.keep < 1:
            parser.error("schedule requires --interval >= 60 and --keep >= 1")
        while True:
            meta = status(args.output / "status")
            delay = meta.get("last_success", 0) + args.interval - time.time()
            if meta["state"] == "ok" and delay > 0:
                time.sleep(min(delay, 3600))
                continue
            try:
                print("verified", create(args.source, args.output, args.keep, args.interval), flush=True)
            except Exception as exc:
                print("backup failed", type(exc).__name__, flush=True)
                time.sleep(min(args.interval, 900))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Backup operation failed:", type(exc).__name__, file=sys.stderr)
        sys.exit(1)
