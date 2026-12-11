"""CLI for Agent Volume Snapshot GC."""
import argparse
import json
from typing import List, Optional
from .core import RetentionPolicy, SnapshotDagGC, SnapshotNode, WorkspaceLease


def _build_demo_gc() -> SnapshotDagGC:
    gc = SnapshotDagGC(RetentionPolicy(keep_last_n=1, max_age_seconds=3600.0, max_chain_depth=4))
    gc.add_snapshot(SnapshotNode("snap-base", "vol-agent", None, created_at=100.0, exclusive_bytes=120_000_000, shared_bytes=400_000_000))
    gc.add_snapshot(SnapshotNode("snap-dead-branch", "vol-agent", "snap-base", created_at=200.0, exclusive_bytes=64_000_000))
    gc.add_snapshot(SnapshotNode("snap-mid", "vol-agent", "snap-base", created_at=300.0, exclusive_bytes=48_000_000))
    gc.add_snapshot(SnapshotNode("snap-live", "vol-agent", "snap-mid", created_at=4800.0, exclusive_bytes=16_000_000))
    gc.acquire_lease(WorkspaceLease("lease-1", "snap-live", "coder-agent", expires_at=9000.0))
    return gc


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="CoW volume snapshot DAG garbage collector and retention pruner")
    parser.add_argument("--manifest", help="Path to JSON snapshot/lease manifest")
    parser.add_argument("--now", type=float, default=5000.0, help="Current epoch timestamp in seconds")
    parser.add_argument("--keep-last", type=int, default=1, help="Minimum snapshots to retain per volume")
    parser.add_argument("--max-age", type=float, default=3600.0, help="Maximum snapshot age in seconds")
    parser.add_argument("--dry-run", action="store_true", help="Compute GC plan without reclaiming snapshots")
    parser.add_argument("--rebase-deep", action="store_true", help="Flatten chains exceeding max_chain_depth")
    args = parser.parse_args(argv)

    if args.manifest:
        with open(args.manifest, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        pol = RetentionPolicy(
            keep_last_n=data.get("keep_last_n", args.keep_last),
            max_age_seconds=data.get("max_age_seconds", args.max_age),
            max_chain_depth=data.get("max_chain_depth", 8),
        )
        gc = SnapshotDagGC(pol)
        for s in data.get("snapshots", []):
            gc.add_snapshot(SnapshotNode(
                snap_id=s["snap_id"],
                volume_id=s["volume_id"],
                parent_id=s.get("parent_id"),
                created_at=float(s["created_at"]),
                exclusive_bytes=int(s["exclusive_bytes"]),
                shared_bytes=int(s.get("shared_bytes", 0)),
                pinned=bool(s.get("pinned", False)),
            ))
        for l in data.get("leases", []):
            gc.acquire_lease(WorkspaceLease(
                lease_id=l["lease_id"],
                snap_id=l["snap_id"],
                agent_id=l.get("agent_id", "agent"),
                expires_at=float(l["expires_at"]),
            ))
    else:
        gc = _build_demo_gc()

    report = gc.collect(now=args.now, dry_run=args.dry_run, rebase_deep_chains=args.rebase_deep)
    print(json.dumps(report.to_dict(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
