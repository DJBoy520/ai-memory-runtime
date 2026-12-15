"""AMR unified admin CLI.

The socket commands preserve the original 2.x interface.  The ``web``
subcommands bootstrap and recover the 2.3 admin console without requiring the
console to be reachable (password reset, certificate rotation, IP allow/deny).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

_ROOT = str(Path(__file__).resolve().parent.parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from src.admin.rpc import AdminClient, AdminRPCError, DEFAULT_ADMIN_SOCKET
from src.admin.web.settings import (
    AdminSettings,
    AdminSettingsError,
    AccessSettings,
    AuthSettings,
    TLSSettings,
    certificate_info_from_file,
    hash_password,
    load_settings,
    save_settings,
    validate_certificate_material,
    verify_password,
    write_tls_material,
)

DEFAULT_DATA_DIR = "data/amr-admin"
MIN_PASSWORD_LENGTH = 12


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _data_dir(value: Optional[str]) -> Path:
    raw = value or os.environ.get("AMR_ADMIN_DATA_DIR") or DEFAULT_DATA_DIR
    return Path(raw).expanduser().absolute()


def _password_from_args(args: argparse.Namespace, label: str = "password") -> str:
    value = getattr(args, "password", None)
    if value:
        return value
    path = getattr(args, "password_file", None)
    if path:
        try:
            value = Path(path).read_text(encoding="utf-8")
        except OSError as exc:
            raise SystemExit(f"无法读取密码文件: {exc}") from None
        value = value.rstrip("\r\n")
        if value:
            return value
        raise SystemExit("密码文件为空")
    env_value = os.environ.get("AMR_ADMIN_PASSWORD")
    if env_value:
        return env_value
    raise SystemExit(f"缺少 {label}：请使用 --password-file（推荐）或 --password，或设置 AMR_ADMIN_PASSWORD")


def _validate_new_password(password: str) -> str:
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        raise SystemExit(f"密码至少 {MIN_PASSWORD_LENGTH} 个字符")
    return password


def _split_csv(values: Optional[Iterable[str]]) -> List[str]:
    result: List[str] = []
    for value in values or []:
        for item in str(value).split(","):
            item = item.strip()
            if item:
                result.append(item)
    return result


def _read_pem(path: str, label: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError as exc:
        raise SystemExit(f"无法读取{label}: {exc}") from None


def _settings_for(data_dir: Path, password: Optional[str] = None) -> AdminSettings:
    env = dict(os.environ)
    if password:
        env["AMR_ADMIN_PASSWORD"] = password
    try:
        return load_settings(data_dir, env=env)
    except AdminSettingsError as exc:
        raise SystemExit(str(exc)) from None


def _print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


# ---------------------------------------------------------------------------
# socket commands
# ---------------------------------------------------------------------------
async def _run_socket_command(args: argparse.Namespace) -> Dict[str, Any]:
    client = AdminClient(socket_path=args.socket, token_file=args.token_file)
    if args.command == "status":
        return await client.status()
    if args.command == "load":
        return await client.load()
    if args.command == "unload":
        return await client.unload()
    if args.command == "collections":
        return await client.collections()
    if args.command == "snapshot":
        return await client.snapshot(args.collection)
    if args.command == "metrics":
        return await client.metrics()
    if args.command == "dead-letters":
        return await client.dead_letters(args.limit)
    if args.command == "replay":
        return await client.replay(args.ids)
    raise SystemExit(f"未知命令: {args.command}")


# ---------------------------------------------------------------------------
# web commands
# ---------------------------------------------------------------------------
def _cmd_web_init(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    settings_path = data_dir / "admin.json"
    if settings_path.exists() and not args.force:
        raise SystemExit(f"{settings_path} 已存在；如需重建请加 --force（会覆盖管理端配置，不影响记忆库）")
    password = _validate_new_password(_password_from_args(args))
    allow = _split_csv(args.allow) or ["127.0.0.1/32", "::1/128"]
    deny = _split_csv(args.deny)
    proxies = _split_csv(args.trusted_proxy)
    try:
        settings = AdminSettings(
            auth=AuthSettings(password_hash=hash_password(password)),
            access=AccessSettings(allow_cidrs=allow, deny_cidrs=deny, trusted_proxies=proxies),
            data_dir=data_dir,
        )
        if args.cert or args.key:
            if not args.cert or not args.key:
                raise SystemExit("--cert 与 --key 必须同时提供")
            cert_pem = _read_pem(args.cert, "证书")
            key_pem = _read_pem(args.key, "私钥")
            client_ca_pem = _read_pem(args.client_ca, "客户端 CA") if args.client_ca else None
            validate_certificate_material(cert_pem, key_pem, client_ca_pem, require_client_cert=args.require_client_cert)
            paths = write_tls_material(data_dir, cert_pem, key_pem, client_ca_pem)
            settings.tls = TLSSettings(
                enabled=True,
                cert_file=paths["cert_file"],
                key_file=paths["key_file"],
                client_ca_file=paths.get("client_ca_file", ""),
                require_client_cert=args.require_client_cert,
            )
        save_settings(settings)
    except (AdminSettingsError, ValueError) as exc:
        raise SystemExit(f"初始化失败: {exc}") from None
    print(f"已写入 {settings_path}")
    print(f"访问白名单: {', '.join(settings.access.allow_cidrs)}")
    print(f"访问黑名单: {', '.join(settings.access.deny_cidrs) or '(空)'}")
    if settings.tls.enabled:
        print(f"TLS: 已启用（{settings.tls.cert_file}）")
    print("下一步: 启动管理端 `python -m src.admin.web`（或 docker compose --profile admin up -d）")
    return 0


def _cmd_web_passwd(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    settings = _settings_for(data_dir)
    password = _validate_new_password(_password_from_args(args, "新密码"))
    if args.current_password:
        if not verify_password(args.current_password, settings.auth.password_hash):
            raise SystemExit("当前密码不正确")
    elif args.current_password_file:
        try:
            current = Path(args.current_password_file).read_text(encoding="utf-8").rstrip("\r\n")
        except OSError as exc:
            raise SystemExit(f"无法读取当前密码文件: {exc}") from None
        if not verify_password(current, settings.auth.password_hash):
            raise SystemExit("当前密码不正确")
    settings.auth.password_hash = hash_password(password)
    save_settings(settings)
    print("管理端密码已更新；已登录会话不会自动失效，必要时重启管理端。")
    return 0


def _cmd_web_cert(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    settings = _settings_for(data_dir)
    if args.disable:
        settings.tls.enabled = False
        save_settings(settings)
        print("已关闭管理端 TLS；重启管理端后生效。")
        return 0
    if not args.cert or not args.key:
        raise SystemExit("需要 --cert 与 --key（或使用 --disable）")
    cert_pem = _read_pem(args.cert, "证书")
    key_pem = _read_pem(args.key, "私钥")
    client_ca_pem = _read_pem(args.client_ca, "客户端 CA") if args.client_ca else None
    try:
        validate_certificate_material(cert_pem, key_pem, client_ca_pem, require_client_cert=args.require_client_cert)
        if args.external:
            paths = {
                "cert_file": str(Path(args.cert).expanduser().absolute()),
                "key_file": str(Path(args.key).expanduser().absolute()),
                "client_ca_file": str(Path(args.client_ca).expanduser().absolute()) if args.client_ca else "",
            }
        else:
            paths = write_tls_material(data_dir, cert_pem, key_pem, client_ca_pem)
        settings.tls = TLSSettings(
            enabled=True,
            cert_file=paths["cert_file"],
            key_file=paths["key_file"],
            client_ca_file=paths.get("client_ca_file", ""),
            require_client_cert=args.require_client_cert,
        )
        save_settings(settings)
    except (AdminSettingsError, ValueError) as exc:
        raise SystemExit(f"证书校验失败: {exc}") from None
    print(f"TLS 已更新: {settings.tls.cert_file}")
    print("重启管理端后生效；不要删除旧证书，直到新证书验证通过。")
    return 0


def _cmd_web_access(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    settings = _settings_for(data_dir)
    allow = _split_csv(args.allow) if args.allow is not None else settings.access.allow_cidrs
    deny = _split_csv(args.deny) if args.deny is not None else settings.access.deny_cidrs
    proxies = _split_csv(args.trusted_proxy) if args.trusted_proxy is not None else settings.access.trusted_proxies
    if args.clear_allow:
        allow = []
    if args.clear_deny:
        deny = []
    try:
        settings.access = AccessSettings(allow_cidrs=allow, deny_cidrs=deny, trusted_proxies=proxies)
        save_settings(settings)
    except (AdminSettingsError, ValueError) as exc:
        raise SystemExit(f"访问列表无效: {exc}") from None
    print(f"allow: {', '.join(settings.access.allow_cidrs) or '(空=不限制)'}")
    print(f"deny : {', '.join(settings.access.deny_cidrs) or '(空)'}")
    print(f"proxy: {', '.join(settings.access.trusted_proxies) or '(空)'}")
    return 0


def _cmd_web_show(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    settings = _settings_for(data_dir)
    payload: Dict[str, Any] = settings.public_dict()
    if settings.tls.enabled and settings.tls.cert_file:
        try:
            payload["certificate"] = certificate_info_from_file(settings.tls.cert_file)
        except Exception as exc:
            payload["certificate"] = {"error": str(exc)}
    _print_json(payload)
    return 0


def _cmd_web_doctor(args: argparse.Namespace) -> int:
    data_dir = _data_dir(getattr(args, "data_dir", None))
    problems: List[str] = []
    warnings: List[str] = []
    try:
        settings = _settings_for(data_dir)
    except SystemExit as exc:
        print(f"[FAIL] 管理端配置: {exc}")
        return 2
    print(f"[ OK ] 数据目录: {data_dir}")
    print(f"[ OK ] admin.json: {settings.path}")
    if not settings.auth.password_set:
        problems.append("未设置管理员密码")
    else:
        print("[ OK ] 管理员密码: 已设置")
    if settings.tls.enabled:
        try:
            info = certificate_info_from_file(settings.tls.cert_file)
            print(f"[ OK ] 证书: {info.get('subject')} / 到期 {info.get('not_after')}")
            if info.get("is_expired") or info.get("not_yet_valid"):
                problems.append("证书已过期或尚未生效")
        except Exception as exc:
            problems.append(f"证书不可读: {exc}")
    else:
        warnings.append("TLS 未启用（仅建议在回环/反向代理后使用）")
    sock = args.socket or os.environ.get("AMR_ADMIN_SOCKET") or DEFAULT_ADMIN_SOCKET
    if Path(sock).exists():
        print(f"[ OK ] admin socket: {sock}")
    else:
        problems.append(f"admin socket 不存在: {sock}")
    token = args.token_file or os.environ.get("AMR_ADMIN_TOKEN_FILE")
    if token and Path(token).is_file():
        print(f"[ OK ] admin token: {token}")
    else:
        problems.append("admin token 文件不可用")
    for warning in warnings:
        print(f"[WARN] {warning}")
    for problem in problems:
        print(f"[FAIL] {problem}")
    return 0 if not problems else 2


# ---------------------------------------------------------------------------
# parser
# ---------------------------------------------------------------------------
def _add_common_admin(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--data-dir", default=argparse.SUPPRESS, help="管理端数据目录（默认 $AMR_ADMIN_DATA_DIR 或 data/amr-admin）")


def _add_password(parser: argparse.ArgumentParser, *, new: bool = True) -> None:
    parser.add_argument("--password", help="明文密码（不推荐；建议用 --password-file）")
    parser.add_argument("--password-file", help="从文件读取密码（推荐）")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="amr-admin", description="AI Memory Runtime admin CLI")
    parser.add_argument("--socket", "-s", default=DEFAULT_ADMIN_SOCKET, help="Admin UDS path")
    parser.add_argument("--token-file", default=os.environ.get("AMR_ADMIN_TOKEN_FILE"), help="Admin token file")
    sub = parser.add_subparsers(dest="command", required=True)

    for name, help_text in (
        ("status", "service/model status"),
        ("load", "load BGE-M3"),
        ("unload", "unload BGE-M3"),
        ("collections", "list Qdrant collections"),
        ("metrics", "print metrics"),
    ):
        sub.add_parser(name, help=help_text)

    snap = sub.add_parser("snapshot", help="create a Qdrant snapshot")
    snap.add_argument("collection")
    dead = sub.add_parser("dead-letters", help="list projection dead letters")
    dead.add_argument("--limit", type=int, default=50)
    replay = sub.add_parser("replay", help="replay projection dead letters")
    replay.add_argument("--ids", type=int, nargs="*", default=None)

    web = sub.add_parser("web", help="manage the web console")
    web_sub = web.add_subparsers(dest="web_command", required=True)

    init = web_sub.add_parser("init", help="create admin.json, password and access lists")
    _add_common_admin(init)
    _add_password(init)
    init.add_argument("--allow", action="append", default=None, help="CIDR allow entry; repeatable/comma separated")
    init.add_argument("--deny", action="append", default=None, help="CIDR deny entry; repeatable/comma separated")
    init.add_argument("--trusted-proxy", action="append", default=None, help="trusted reverse proxy CIDR")
    init.add_argument("--cert", help="TLS certificate PEM (enables HTTPS)")
    init.add_argument("--key", help="TLS private key PEM")
    init.add_argument("--client-ca", help="optional client CA PEM (mTLS)")
    init.add_argument("--require-client-cert", action="store_true")
    init.add_argument("--force", action="store_true", help="overwrite existing admin.json")
    init.set_defaults(func=_cmd_web_init)

    passwd = web_sub.add_parser("passwd", help="change the admin password")
    _add_common_admin(passwd)
    _add_password(passwd)
    passwd.add_argument("--current-password", help="current password (optional)")
    passwd.add_argument("--current-password-file", help="file with current password")
    passwd.set_defaults(func=_cmd_web_passwd)

    cert = web_sub.add_parser("cert", help="validate and install/replace TLS material")
    _add_common_admin(cert)
    cert.add_argument("--cert", help="certificate chain PEM")
    cert.add_argument("--key", help="private key PEM")
    cert.add_argument("--client-ca", help="optional client CA PEM")
    cert.add_argument("--require-client-cert", action="store_true")
    cert.add_argument("--external", action="store_true", help="store paths instead of copying into the data dir")
    cert.add_argument("--disable", action="store_true", help="disable HTTPS")
    cert.set_defaults(func=_cmd_web_cert)

    access = web_sub.add_parser("access", help="replace IP allow/deny lists")
    _add_common_admin(access)
    access.add_argument("--allow", action="append", default=None)
    access.add_argument("--deny", action="append", default=None)
    access.add_argument("--trusted-proxy", action="append", default=None)
    access.add_argument("--clear-allow", action="store_true")
    access.add_argument("--clear-deny", action="store_true")
    access.set_defaults(func=_cmd_web_access)

    show = web_sub.add_parser("show", help="print redacted admin settings")
    _add_common_admin(show)
    show.set_defaults(func=_cmd_web_show)

    doctor = web_sub.add_parser("doctor", help="check admin console prerequisites")
    _add_common_admin(doctor)
    doctor.add_argument("--socket", default=None)
    doctor.add_argument("--token-file", default=None)
    doctor.set_defaults(func=_cmd_web_doctor)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "web":
        return int(args.func(args))
    try:
        result = asyncio.run(_run_socket_command(args))
    except (AdminRPCError, ConnectionError, RuntimeError, OSError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
