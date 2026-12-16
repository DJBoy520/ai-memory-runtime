"""One filter contract for exact, semantic and chronological reads."""
from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from qdrant_client import models

from src.interfaces.ipc.errors import RpcInvalidArgument, RpcSearchUnavailable
from src.service.memory_status import CANONICAL_STATUSES, normalize_status

logger = logging.getLogger(__name__)
MEMORY_ID = re.compile(r"(?<![A-Za-z0-9_])mem_(?:\d{8}_[0-9a-f]{6,}(?:_chunk_\d+)?|[0-9a-f]{32})(?![A-Za-z0-9_])")
STANDARDS = "crypto_standards"
OBSOLETE = ("obsolete", "withdrawn", "OBSOLETE", "WITHDRAWN")


def timestamp(value, timezone):
    if value is None or value == "":
        return None
    try:
        if type(value) in (int, float) or str(value).strip().isdigit():
            return int(value)
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo(timezone))
        return int(dt.timestamp())
    except (ValueError, KeyError, OverflowError, OSError):
        raise RpcInvalidArgument("Invalid time parameter: use epoch seconds or ISO-8601") from None


def targets(config, primary, collection_name, collections):
    if collection_name is not None:
        if collections:
            raise RpcInvalidArgument("Pass either collection_name or collections, not both")
        collections = collection_name
    if collections is None:
        collections = ["ai_memory"]
    if isinstance(collections, str):
        collections = [collections]
    if not isinstance(collections, list):
        raise RpcInvalidArgument("collections must be a list or string")
    resolved = []
    for name in collections:
        if name not in config.allowed_collections or name not in ("ai_memory", STANDARDS):
            raise RpcInvalidArgument(f"Collection '{name}' is not searchable via this API")
        physical = primary if name == "ai_memory" else name
        if physical not in resolved:
            resolved.append(physical)
    return resolved


@dataclass(frozen=True)
class Filters:
    projects: tuple
    types: tuple
    prefix: str
    scope: str | None
    statuses: tuple
    start: int | None
    end: int | None
    include_obsolete: bool
    enforce_standard_status: bool

    @classmethod
    def parse(cls, config, project, types, scope, status, history, start, end, obsolete):
        projects = ()
        if project and project != "all":
            projects = tuple(dict.fromkeys([project, *config.project_fallback_ids]))
        if isinstance(history, str):
            history = history.strip().lower() in ("1", "true", "yes", "on")
        raw = status if isinstance(status, list) else [status] if status else []
        allowed = {normalize_status(s) for s in raw} if raw else {"ACTIVE"}
        if not status and history:
            allowed.add("HISTORICAL")
        if not allowed <= CANONICAL_STATUSES:
            raise RpcInvalidArgument("Invalid status")
        if "HISTORICAL" in allowed:
            allowed.update(("SUPERSEDED", "ARCHIVED"))
        prefix = ""
        if isinstance(types, str) and types.endswith("/*"):
            prefix, types = types[:-1], None
        types = tuple(types) if isinstance(types, list) else (types,) if types else ()
        start, end = timestamp(start, config.local_timezone), timestamp(end, config.local_timezone)
        if start is not None and end is not None and end < start:
            raise RpcInvalidArgument("time_to must be >= time_from")
        return cls(projects, types, prefix, scope, tuple(sorted(allowed)), start, end,
                   obsolete, config.collection_status_enforcement.get(STANDARDS, False))

    def enforce(self, name):
        return name != STANDARDS or self.enforce_standard_status

    def matches(self, p, name):
        if self.projects and p.get("project_id") not in self.projects:
            return False
        if self.enforce(name) and normalize_status(p.get("status")) not in self.statuses:
            return False
        if self.scope and p.get("scope") != self.scope:
            return False
        kind = p.get("type") or p.get("memory_type") or "general"
        if (self.types and kind not in self.types) or not kind.startswith(self.prefix):
            return False
        created = p.get("created_at")
        if self.start is not None and (created is None or created < self.start):
            return False
        if self.end is not None and (created is None or created > self.end):
            return False
        return not (name == STANDARDS and not self.include_obsolete and p.get("verified") is True
                    and str(p.get("standard_status")).lower() in ("obsolete", "withdrawn"))

    def qdrant_filter(self, name, *, with_status):
        must, exclude = [], []
        if self.projects:
            must.append(models.FieldCondition(key="project_id", match=models.MatchAny(any=list(self.projects))))
        if self.types:
            must.append(models.Filter(should=[
                models.FieldCondition(key=k, match=models.MatchAny(any=list(self.types)))
                for k in ("type", "memory_type")
            ]))
        if self.scope:
            must.append(models.FieldCondition(key="scope", match=models.MatchValue(value=self.scope)))
        if self.start is not None or self.end is not None:
            must.append(models.FieldCondition(key="created_at", range=models.Range(gte=self.start, lte=self.end)))
        if with_status and self.enforce(name):
            statuses = list(self.statuses) + [s.lower() for s in self.statuses]
            must.append(models.FieldCondition(key="status", match=models.MatchAny(any=statuses)))
        if name == STANDARDS and not self.include_obsolete:
            exclude.append(models.Filter(must=[
                models.FieldCondition(key="standard_status", match=models.MatchAny(any=list(OBSOLETE))),
                models.FieldCondition(key="verified", match=models.MatchValue(value=True)),
            ]))
        return models.Filter(must=must or None, must_not=exclude or None)


def result(p, name, method, score=None):
    stored = p.get("final_score")
    return {
        "memory_id": p.get("memory_id") or p.get("standard_id") or "",
        "version": p.get("version", 1), "content": p.get("content") or p.get("text", ""),
        "project_id": p.get("project_id", "global"), "type": p.get("type") or p.get("memory_type", "general"),
        "status": (p.get("status") or p.get("standard_status") or "").upper() or None,
        "created_by_agent": p.get("created_by_agent") or p.get("source_agent", "system"),
        "updated_by_agent": p.get("updated_by_agent") or p.get("source_agent", "system"),
        "score": score, "vector_score": score, "final_score": score,
        "stored_score": round(stored, 4) if method == "semantic" and isinstance(stored, (int, float)) else None,
        "matched_by": method, "collection": name, "scope": p.get("scope", "global"),
        "created_at": p.get("created_at"), "updated_at": p.get("updated_at"),
        "subject": p.get("subject") or p.get("file_name", ""),
        "predicate": p.get("predicate", ""), "object": p.get("object"),
        "standard_id": p.get("standard_id"), "standard_status": p.get("standard_status"),
        "superseded_by": p.get("superseded_by"), "chunk_idx": p.get("chunk_idx"),
        "total_chunks": p.get("total_chunks"),
    }


def browse_index(qdrant, name, filters, limit):
    # Scroll order is by point ID. Keep only the newest K across *all* pages.
    items, offset = [], None
    condition = filters.qdrant_filter(name, with_status=True)
    while True:
        points, offset = qdrant.client.scroll(collection_name=name, scroll_filter=condition,
                                              limit=256, offset=offset, with_payload=True, with_vectors=False)
        for point in points:
            p = point.payload or {}
            if filters.matches(p, name):
                items.append(result(p, name, "time_browse"))
        items.sort(key=by_time, reverse=True)
        del items[limit:]
        if offset is None:
            return items


def by_time(item):
    return item["created_at"] or 0, item["memory_id"], item.get("chunk_idx") or 0


def search_index(qdrant, name, filters, vector, limit, threshold, ids):
    hits = []
    for mid in ids:
        resolved, seen = mid, set()
        for hop in range(4):
            info = qdrant.get_point_by_memory_id(resolved, collections=[name])
            if not info:
                break
            p = info["payload"]
            target = p.get("superseded_by")
            if normalize_status(p.get("status")) == "HISTORICAL" and target and "ACTIVE" in filters.statuses:
                seen.add(resolved)
                if target in seen:
                    break
                resolved = target
                continue
            if filters.matches(p, name):
                item = result(p, name, "exact_id", 1.0)
                item["superseded_from"] = mid if resolved != mid else None
                hits.append(item)
            break
    points = qdrant.search_points(
        collection_name=name, query_vector=vector, limit=limit * (4 if filters.prefix else 1),
        score_threshold=threshold, allowed_statuses=list(filters.statuses),
        enforce_status=filters.enforce(name), extra_filter=filters.qdrant_filter(name, with_status=False),
    )
    for point in points:
        p = point.payload or {}
        if filters.matches(p, name):
            hits.append(result(p, name, "semantic", round(float(point.score), 4)))
    return hits


async def search(service, query, names, filters, limit, threshold, sort_by):
    browse = not (query or "").strip()
    timed = filters.start is not None or filters.end is not None
    if not names or (browse and not timed):
        return {"results": [], "total": 0}
    limit = max(1, min(limit, 20))
    if browse:
        jobs = [asyncio.to_thread(browse_index, service.qdrant, name, filters, limit) for name in names]
    else:
        ids = list(dict.fromkeys(MEMORY_ID.findall(query)))[:limit]
        vector = (await service.engine.embed([query]))[0]
        jobs = [asyncio.to_thread(search_index, service.qdrant, name, filters, vector, limit, threshold, ids)
                for name in names]
    failed, exact, ranked = [], [], []
    for name, rows in zip(names, await asyncio.gather(*jobs, return_exceptions=True)):
        if isinstance(rows, asyncio.CancelledError):
            raise rows
        if isinstance(rows, Exception):
            logger.error("Read failed for %s (%s)", name, type(rows).__name__)
            failed.append(name)
            continue
        # 2.4 retains index-only legacy records, but a committed deletion,
        # edit or status change always takes precedence over its projection.
        current = {}
        if name != STANDARDS and rows:
            current = await asyncio.to_thread(
                service.session_store.read_search_candidates, name, [r["memory_id"] for r in rows]
            )
        for item in rows:
            row = current.get(item["memory_id"])
            if row and (not filters.matches(row, name) or item["version"] != row["version"]
                        or item["content"] != row["content"]):
                continue
            (exact if item["matched_by"] == "exact_id" else ranked).append(item)
    if len(failed) == len(names):
        raise RpcSearchUnavailable("Search backend unavailable", data={"failed_collections": failed})
    if browse or sort_by == "created_at_desc":
        ranked.sort(key=by_time, reverse=True)
    else:
        ranked.sort(key=lambda x: (x["score"], x["updated_at"] or 0), reverse=True)
    unique = {}
    for item in exact + ranked:
        key = (item["collection"], item["memory_id"], item["chunk_idx"])
        unique.setdefault(key, item)
    items = list(unique.values())[:limit]
    response = {"results": items, "total": len(items)}
    if failed:
        response.update(partial=True, failed_collections=failed)
    if browse:
        response["matched_by_note"] = "time_browse (empty query + time window)"
    if sort_by == "created_at_desc":
        response["sort_by"] = sort_by
    if timed:
        response["time_window"] = {"from": filters.start, "to": filters.end}
        key = "scanned_missing_created_at" if browse else "returned_missing_created_at"
        response["coverage"] = {key: 0, "note": "Records without created_at cannot be time-filtered"}
    if STANDARDS in names and not filters.include_obsolete:
        response["validity_filter"] = {"applied": True, "include_obsolete": False,
                                       "note": "verified obsolete/withdrawn points excluded"}
    return response
