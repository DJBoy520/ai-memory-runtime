"""Admin UDS JSON-RPC client shared by CLI and the web console.

The admin socket is the only control plane used by the console.  Business data
is never read from SQLite by the console process: every read/write goes through
a daemon admin method so the single-writer invariant stays intact.
"""
from __future__ import annotations

import asyncio
import os
from typing import Any, Dict, Optional

from src.interfaces.adapter.credential import read_token
from src.interfaces.ipc.protocol import make_jsonrpc_request, read_frame, write_frame

DEFAULT_ADMIN_SOCKET = f"/run/user/{os.getuid()}/qdrant-bge-admin.sock"
DEFAULT_TIMEOUT = 10.0


class AdminRPCError(RuntimeError):
    """A structured error returned by the daemon admin socket."""

    def __init__(self, code: Any, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


class AdminClient:
    def __init__(
        self,
        socket_path: Optional[str] = None,
        token_file: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self.socket_path = socket_path or os.environ.get("AMR_ADMIN_SOCKET") or DEFAULT_ADMIN_SOCKET
        self.token_file = token_file or os.environ.get("AMR_ADMIN_TOKEN_FILE")
        self.timeout = timeout
        self._request_id = 0

    def _next_id(self) -> int:
        self._request_id += 1
        return self._request_id

    def _auth_token(self) -> Optional[str]:
        if not self.token_file:
            return None
        try:
            return read_token(self.token_file)
        except (OSError, ValueError, TypeError) as exc:
            raise RuntimeError("Admin credential unavailable or invalid") from exc

    async def call(self, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        if not os.path.exists(self.socket_path):
            raise ConnectionError(f"Admin socket not found at '{self.socket_path}'")
        reader, writer = await asyncio.open_unix_connection(self.socket_path)
        try:
            req = make_jsonrpc_request(method=method, params=params or {}, req_id=self._next_id())
            token = self._auth_token()
            if token is not None:
                req["auth_token"] = token
            await write_frame(writer, req)
            resp = await asyncio.wait_for(read_frame(reader), timeout=self.timeout)
            if not isinstance(resp, dict):
                raise RuntimeError("Invalid admin response")
            err = resp.get("error")
            if err:
                raise AdminRPCError(err.get("code"), str(err.get("message", "admin error")), err.get("data"))
            result = resp.get("result", {})
            return result if isinstance(result, dict) else {"result": result}
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    # -- typed convenience wrappers -------------------------------------
    async def status(self) -> Dict[str, Any]:
        return await self.call("admin.status")

    async def load(self) -> Dict[str, Any]:
        return await self.call("admin.load")

    async def unload(self) -> Dict[str, Any]:
        return await self.call("admin.unload")

    async def collections(self) -> Dict[str, Any]:
        return await self.call("admin.collections")

    async def snapshot(self, collection_name: str) -> Dict[str, Any]:
        return await self.call("admin.snapshot", {"collection": collection_name})

    async def metrics(self) -> Dict[str, Any]:
        return await self.call("status.metrics")

    async def dead_letters(self, limit: int = 50) -> Dict[str, Any]:
        return await self.call("outbox.list_dead_letters", {"limit": limit})

    async def replay(self, task_ids=None) -> Dict[str, Any]:
        params: Dict[str, Any] = {}
        if task_ids:
            params["task_ids"] = task_ids
        return await self.call("outbox.replay", params)

    async def overview(self) -> Dict[str, Any]:
        return await self.call("admin.overview")

    async def projects(self) -> Dict[str, Any]:
        return await self.call("admin.projects")

    async def list_memories(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.memories.list", params)

    async def get_memory(self, memory_id: str) -> Dict[str, Any]:
        return await self.call("admin.memories.get", {"memory_id": memory_id})

    async def update_memory(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.memories.update", params)

    async def update_memory_status(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.memories.status", params)

    async def delete_memory(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.memories.delete", params)

    async def list_candidates(self, project_id: str, limit: int = 20) -> Dict[str, Any]:
        return await self.call("admin.candidates.list", {"project_id": project_id, "limit": limit})

    async def approve_candidate(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.candidates.approve", params)

    async def reject_candidate(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.candidates.reject", params)

    async def outbox_summary(self) -> Dict[str, Any]:
        return await self.call("admin.outbox.summary")

    async def list_sessions(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.sessions.list", params)

    async def get_session(self, session_id: str) -> Dict[str, Any]:
        return await self.call("admin.sessions.get", {"session_id": session_id})

    async def audit(self, **params: Any) -> Dict[str, Any]:
        return await self.call("admin.audit.list", params)

    async def system_info(self) -> Dict[str, Any]:
        return await self.call("admin.system.info")

    async def get_config(self) -> Dict[str, Any]:
        return await self.call("admin.config.get")

    async def update_config(self, updates: Dict[str, Any], *, actor: str = "admin",
                            expected_version: Optional[int] = None) -> Dict[str, Any]:
        params = {"updates": updates, "actor": actor}
        if expected_version is not None:
            params["expected_version"] = expected_version
        return await self.call("admin.config.update", params)

    async def record_audit(self, action: str, target: str, detail: Dict[str, Any], *, actor: str = "admin") -> Dict[str, Any]:
        return await self.call(
            "admin.audit.record",
            {"action": action, "target": target, "detail": detail, "actor": actor},
        )
