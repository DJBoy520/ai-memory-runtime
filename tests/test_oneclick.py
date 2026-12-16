"""Exercise the real installer with Docker replaced by a local command recorder."""
import os
from pathlib import Path
import subprocess

import yaml


def test_installer_healthcheck_and_rerun(tmp_path):
    script = Path(__file__).resolve().parents[1] / "deploy/docker/oneclick.sh"
    docker = tmp_path / "docker"
    docker.write_text("""#!/bin/sh
case "$*" in
    *'ps -q '*) echo test-id ;;
    inspect*) echo healthy ;;
esac
""")
    docker.chmod(0o700)
    (tmp_path / "pytorch_model.bin").touch()
    dest = tmp_path / "new"
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}",
               AMR_DIR=str(dest), AMR_MODEL_DIR=str(tmp_path), AMR_IP="127.0.0.1",
               AMR_QDRANT_URL="http://example.invalid", AMR_QDRANT_API_KEY="synthetic",
               AMR_WITH_ADMIN="1", AMR_CHOWN_UID=str(os.getuid()))
    subprocess.run(["bash", script], env=env, check=True, timeout=15)
    compose = yaml.safe_load((dest/"docker-compose.yml").read_text())
    cmd = compose["services"]["amr-admin"]["healthcheck"]["test"][1].replace("$$", "$")
    (tmp_path/"curl").write_text('#!/bin/sh\necho "$2"\n')
    (tmp_path/"curl").chmod(0o700)
    for tls, protocol in [("1", "https"), ("0", "http")]:
        result = subprocess.check_output(["sh", "-c", cmd], text=True,
                                         env=dict(env, AMR_ADMIN_TLS_ENABLED=tls, AMR_ADMIN_PORT="8901"))
        assert result.strip() == f"{protocol}://127.0.0.1:8901/healthz"
    files = {f: f.read_bytes() for f in dest.rglob("*") if f.is_file()}
    assert subprocess.run(["bash", script], env=env, timeout=15).returncode != 0
    assert all(path.read_bytes() == original for path, original in files.items())
