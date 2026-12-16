"""Exercise the actual encoder, outbox and read service on a private, disposable corpus."""
import argparse
import asyncio
import json
import os
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.eval_retrieval import GoldenQuery, ServiceRetrievalBackend, evaluate_dataset


def threshold_comparison(rows):
    """Simulate dropping low scores without changing any deployed threshold."""
    semantic = [r for r in rows if r["category"] == "semantic"]
    unknown = [r for r in rows if r["category"] == "no_result"]
    table = {}
    for score in (.40, .50, .55, .60, .65, .70, .75, .80):
        def keep(row):
            return row["top_score"] is not None and row["top_score"] >= score
        table[f"{score:.2f}"] = {
            "hit_at_1": round(sum(keep(r) and r["hit_at_1"] for r in semantic) / len(semantic), 4),
            "noise": round(sum(keep(r) for r in unknown) / len(unknown), 4),
        }
    return table


def evaluate(args, root, stack):
    from config.settings import AppConfig
    from scripts.quickstart_runtime import SerialQdrant
    from src.core.engine import BGEM3Engine
    from src.core.qdrant import QdrantManager
    from src.core.session_store import SessionStore
    from src.service.memory_service import MemoryService
    from src.service.outbox_worker import OutboxWorker

    corpus = json.loads(args.corpus.read_text())
    cfg = AppConfig(storage={"sqlite_path": str(root / "sessions.db")},
                    model={"name_or_path": str(args.model), "device": args.device,
                           "fp16": args.device.startswith("cuda"), "idle_timeout_seconds": 0},
                    qdrant={"collections": ["ai_memory"]})
    engine = BGEM3Engine(config=cfg.model, model_path=str(args.model), crash_count_path=root / "crashes")
    stack.callback(engine.close)
    db = SessionStore(config=cfg)
    stack.callback(db.close)
    manager = QdrantManager(config=cfg.qdrant, client=SerialQdrant(root / "index"))
    stack.callback(QdrantManager.reset_instance)
    service = MemoryService(engine, manager, db, cfg)
    stack.callback(service.close)
    facts = corpus["facts"]
    retired = corpus["retired"]
    if not facts or not retired or not corpus["unanswerable"]:
        raise ValueError("All three corpus sections must have examples")
    size = len(facts) + len(retired) + 1
    worker = OutboxWorker(db, manager, engine, cfg, batch_size=size, lock_path=root / "worker.lock")
    asyncio.run(engine.embed(["warmup"]))
    start = time.monotonic()
    ids = [f"mem_20261216_{i:06x}" for i in range(size)]
    for i, body in enumerate([f[0] for f in facts] + retired + [facts[0][0]]):
        db.create_memory_v3(ids[i], body, project_id="other" if i == size - 1 else "app")
    if asyncio.run(worker.run_once()) != size:
        raise RuntimeError("Incomplete projection")
    projection_ms = round((time.monotonic() - start) * 1000, 1)
    # Leave old high-scoring vectors in place deliberately while querying.
    blocked = ids[len(facts):-1]
    for mid in blocked:
        asyncio.run(service.memory_delete(mid, reason="superseded"))
    queries = []
    for i, (_, *questions) in enumerate(facts):
        if not questions:
            raise ValueError("Each fact needs at least one query")
        for j, question in enumerate(questions):
            queries.append(GoldenQuery(f"fact-{i}-{j}", question, "semantic", "app", [ids[i]], blocked))
        queries.append(GoldenQuery(f"id-{i}", ids[i], "exact_id", "app", [ids[i]], blocked))
    for i, question in enumerate(corpus["unanswerable"]):
        queries.append(GoldenQuery(f"none-{i}", question, "no_result", "app", [], blocked))
    for i, body in enumerate(retired):
        queries.append(GoldenQuery(f"retired-{i}", body, "withdrawn", "app", [], blocked))
    backend = ServiceRetrievalBackend(service)
    metrics, rows, groups = evaluate_dataset(queries, backend, noise_threshold=args.noise_threshold)
    semantic = groups["by_category"]["semantic"]
    passed = (metrics["gates"]["passed"] and semantic["hit_at_1"] >= args.min_hit
              and semantic["recall_at_5"] >= args.min_recall
              and metrics["no_result_noise_rate"] <= args.max_noise)
    return {"passed": passed, "version": (ROOT / "VERSION").read_text().strip(), "device": engine.device,
            "projection_ms": projection_ms, "projected": size,
            "limits": {k: getattr(args, k) for k in ("noise_threshold", "min_hit", "min_recall", "max_noise")},
            "thresholds": threshold_comparison(rows), "overall": metrics, "categories": groups["by_category"], "queries": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", type=Path, default=ROOT / "models/bge-m3")
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--corpus", type=Path, default=ROOT / "tests/golden/runtime.json")
    parser.add_argument("--json", type=Path)
    parser.add_argument("--noise-threshold", type=float, default=.60)
    parser.add_argument("--min-hit", type=float, default=.80)
    parser.add_argument("--min-recall", type=float, default=.95)
    parser.add_argument("--max-noise", type=float, default=.20)
    args = parser.parse_args()
    if not args.model.is_dir() or not all(0 <= v <= 1 for v in (
            args.min_hit, args.min_recall, args.max_noise, args.noise_threshold)):
        parser.error("Provide a local model directory and thresholds in [0, 1]")
    os.environ["HF_HUB_OFFLINE"] = "1"
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        os.environ.update(AMR_CONFIG_PATH=str(root / "isolated.yaml"), XDG_RUNTIME_DIR=tmp)
        report = evaluate(args, root, stack)
    if args.json:
        args.json.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: report[k] for k in ("passed", "projection_ms", "overall", "categories")}))
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    sys.exit(main())
