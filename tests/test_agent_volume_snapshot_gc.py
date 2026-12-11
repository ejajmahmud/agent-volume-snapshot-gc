import contextlib
import io
import json
import os
import tempfile
import unittest
from agent_volume_snapshot_gc import (
    RetentionPolicy,
    SnapshotDagError,
    SnapshotDagGC,
    SnapshotNode,
    SnapshotState,
    WorkspaceLease,
)
from agent_volume_snapshot_gc.cli import main


class TestAgentVolumeSnapshotGc(unittest.TestCase):
    def test_reclaims_expired_leaf_while_protecting_live_ancestor(self):
        gc = SnapshotDagGC(RetentionPolicy(keep_last_n=1, max_age_seconds=1000.0))
        gc.add_snapshot(SnapshotNode("root", "vol-a", None, created_at=10.0, exclusive_bytes=100, shared_bytes=500))
        gc.add_snapshot(SnapshotNode("orphan", "vol-a", "root", created_at=20.0, exclusive_bytes=250))
        gc.add_snapshot(SnapshotNode("head", "vol-a", "root", created_at=1950.0, exclusive_bytes=80))
        report = gc.collect(now=2000.0)
        self.assertEqual(report.reclaimed_ids, ["orphan"])
        self.assertEqual(report.freed_bytes, 250)
        self.assertIn("root", report.blocked_ancestors)
        self.assertEqual(report.retained_count, 2)

    def test_cascading_leaf_to_root_reclamation_of_dead_chain(self):
        gc = SnapshotDagGC(RetentionPolicy(keep_last_n=1, max_age_seconds=500.0))
        gc.add_snapshot(SnapshotNode("r", "vol-1", None, created_at=10.0, exclusive_bytes=100, shared_bytes=300))
        gc.add_snapshot(SnapshotNode("c1", "vol-1", "r", created_at=20.0, exclusive_bytes=50))
        gc.add_snapshot(SnapshotNode("c2", "vol-1", "c1", created_at=30.0, exclusive_bytes=75))
        gc.add_snapshot(SnapshotNode("new-root", "vol-1", None, created_at=990.0, exclusive_bytes=40))
        report = gc.collect(now=1000.0)
        self.assertEqual(set(report.reclaimed_ids), {"r", "c1", "c2"})
        self.assertEqual(report.freed_bytes, 100 + 300 + 50 + 75)

    def test_active_lease_and_pin_protect_expired_snapshots(self):
        gc = SnapshotDagGC(RetentionPolicy(keep_last_n=0, max_age_seconds=100.0))
        gc.add_snapshot(SnapshotNode("s-pin", "v1", None, created_at=0.0, exclusive_bytes=100, pinned=True))
        gc.add_snapshot(SnapshotNode("s-lease", "v1", None, created_at=0.0, exclusive_bytes=100))
        gc.acquire_lease(WorkspaceLease("l1", "s-lease", "agent-x", expires_at=500.0))
        report = gc.collect(now=300.0)
        self.assertEqual(report.reclaimed_ids, [])
        # After lease expiry, s-lease becomes reclaimable while s-pin remains protected
        report2 = gc.collect(now=600.0)
        self.assertEqual(report2.reclaimed_ids, ["s-lease"])

    def test_rebase_deep_chain_frees_expired_ancestors(self):
        gc = SnapshotDagGC(RetentionPolicy(keep_last_n=1, max_age_seconds=100.0, max_chain_depth=2))
        gc.add_snapshot(SnapshotNode("n0", "v1", None, created_at=0.0, exclusive_bytes=100, shared_bytes=200))
        gc.add_snapshot(SnapshotNode("n1", "v1", "n0", created_at=10.0, exclusive_bytes=50))
        gc.add_snapshot(SnapshotNode("n2", "v1", "n1", created_at=20.0, exclusive_bytes=50))
        gc.add_snapshot(SnapshotNode("n3", "v1", "n2", created_at=990.0, exclusive_bytes=25))
        report = gc.collect(now=1000.0, rebase_deep_chains=True)
        self.assertIn("n3", report.rebased_ids)
        self.assertEqual(set(report.reclaimed_ids), {"n0", "n1", "n2"})
        self.assertEqual(report.max_depth_after, 0)

    def test_dry_run_does_not_mutate_snapshot_state(self):
        gc = SnapshotDagGC(RetentionPolicy(keep_last_n=0, max_age_seconds=10.0))
        node = gc.add_snapshot(SnapshotNode("s1", "v1", None, created_at=0.0, exclusive_bytes=512))
        report = gc.collect(now=100.0, dry_run=True)
        self.assertEqual(report.reclaimed_ids, ["s1"])
        self.assertEqual(node.state, SnapshotState.ACTIVE)

    def test_invalid_dag_operations_raise_error(self):
        gc = SnapshotDagGC()
        with self.assertRaises(SnapshotDagError):
            SnapshotNode("self-loop", "v1", "self-loop", created_at=0.0, exclusive_bytes=10)
        with self.assertRaises(SnapshotDagError):
            gc.add_snapshot(SnapshotNode("child", "v1", "missing-parent", created_at=0.0, exclusive_bytes=10))

    def test_cli_demo_and_manifest_mode(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertIn("snap-dead-branch", out["reclaimed_ids"])

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "manifest.json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump({
                    "keep_last_n": 0,
                    "max_age_seconds": 50,
                    "snapshots": [
                        {"snap_id": "a", "volume_id": "v", "parent_id": None, "created_at": 0, "exclusive_bytes": 1024}
                    ],
                }, fh)
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = main(["--manifest", path, "--now", "200"])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(buf2.getvalue())["freed_bytes"], 1024)
