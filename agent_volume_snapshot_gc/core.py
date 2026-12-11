"""Core reference-counted CoW snapshot DAG garbage collector and retention pruner."""
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class SnapshotState(str, Enum):
    ACTIVE = "active"
    MARKED = "marked"
    RECLAIMED = "reclaimed"


class SnapshotDagError(ValueError):
    """Raised when snapshot DAG invariants or lease operations are violated."""


@dataclass
class SnapshotNode:
    snap_id: str
    volume_id: str
    parent_id: Optional[str]
    created_at: float
    exclusive_bytes: int
    shared_bytes: int = 0
    pinned: bool = False
    labels: Dict[str, str] = field(default_factory=dict)
    state: SnapshotState = SnapshotState.ACTIVE

    def __post_init__(self) -> None:
        if not self.snap_id or not self.volume_id:
            raise SnapshotDagError("snap_id and volume_id must be non-empty")
        if self.exclusive_bytes < 0 or self.shared_bytes < 0:
            raise SnapshotDagError("Snapshot byte sizes cannot be negative")
        if self.parent_id == self.snap_id:
            raise SnapshotDagError(f"Snapshot {self.snap_id!r} cannot be its own parent")

    @property
    def total_bytes(self) -> int:
        return self.exclusive_bytes + self.shared_bytes

    def to_dict(self) -> Dict[str, Any]:
        return {
            "snap_id": self.snap_id,
            "volume_id": self.volume_id,
            "parent_id": self.parent_id,
            "created_at": self.created_at,
            "exclusive_bytes": self.exclusive_bytes,
            "shared_bytes": self.shared_bytes,
            "pinned": self.pinned,
            "labels": dict(self.labels),
            "state": self.state.value,
        }


@dataclass(frozen=True)
class WorkspaceLease:
    lease_id: str
    snap_id: str
    agent_id: str
    expires_at: float

    def is_active(self, now: float) -> bool:
        return now < self.expires_at


@dataclass(frozen=True)
class RetentionPolicy:
    keep_last_n: int = 2
    max_age_seconds: float = 86400.0
    protect_pinned: bool = True
    protect_active_leases: bool = True
    max_chain_depth: int = 8

    def __post_init__(self) -> None:
        if self.keep_last_n < 0 or self.max_age_seconds < 0:
            raise SnapshotDagError("keep_last_n and max_age_seconds must be non-negative")
        if self.max_chain_depth < 1:
            raise SnapshotDagError("max_chain_depth must be >= 1")


@dataclass
class GcPlan:
    now: float
    reclaimable_ids: List[str]
    blocked_ancestors: Dict[str, int]
    protected_reasons: Dict[str, List[str]]
    reclaimable_bytes: int
    rebase_candidates: List[str]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "now": self.now,
            "reclaimable_ids": self.reclaimable_ids,
            "blocked_ancestors": self.blocked_ancestors,
            "protected_reasons": self.protected_reasons,
            "reclaimable_bytes": self.reclaimable_bytes,
            "rebase_candidates": self.rebase_candidates,
        }


@dataclass
class GcReport:
    now: float
    dry_run: bool
    reclaimed_ids: List[str]
    rebased_ids: List[str]
    freed_bytes: int
    retained_bytes: int
    retained_count: int
    max_depth_after: int
    blocked_ancestors: Dict[str, int]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "now": self.now,
            "dry_run": self.dry_run,
            "reclaimed_ids": self.reclaimed_ids,
            "rebased_ids": self.rebased_ids,
            "freed_bytes": self.freed_bytes,
            "retained_bytes": self.retained_bytes,
            "retained_count": self.retained_count,
            "max_depth_after": self.max_depth_after,
            "blocked_ancestors": self.blocked_ancestors,
        }


class SnapshotDagGC:
    """Manages CoW volume snapshot DAGs, leases, chain rebasing, and refcount GC."""

    def __init__(self, policy: Optional[RetentionPolicy] = None) -> None:
        self.policy = policy or RetentionPolicy()
        self._snapshots: Dict[str, SnapshotNode] = {}
        self._leases: Dict[str, WorkspaceLease] = {}

    def add_snapshot(self, node: SnapshotNode) -> SnapshotNode:
        if node.snap_id in self._snapshots:
            raise SnapshotDagError(f"Duplicate snapshot id {node.snap_id!r}")
        if node.parent_id is not None and node.parent_id not in self._snapshots:
            raise SnapshotDagError(f"Parent snapshot {node.parent_id!r} not found for {node.snap_id!r}")
        if node.parent_id is not None:
            parent = self._snapshots[node.parent_id]
            if parent.state == SnapshotState.RECLAIMED:
                raise SnapshotDagError(f"Cannot attach child {node.snap_id!r} to reclaimed parent {node.parent_id!r}")
        self._snapshots[node.snap_id] = node
        self._verify_acyclic(node.snap_id)
        return node

    def acquire_lease(self, lease: WorkspaceLease) -> WorkspaceLease:
        if lease.snap_id not in self._snapshots:
            raise SnapshotDagError(f"Cannot lease unknown snapshot {lease.snap_id!r}")
        if self._snapshots[lease.snap_id].state == SnapshotState.RECLAIMED:
            raise SnapshotDagError(f"Cannot lease reclaimed snapshot {lease.snap_id!r}")
        self._leases[lease.lease_id] = lease
        return lease

    def release_lease(self, lease_id: str) -> None:
        self._leases.pop(lease_id, None)

    def _active_snapshots(self) -> Dict[str, SnapshotNode]:
        return {sid: s for sid, s in self._snapshots.items() if s.state != SnapshotState.RECLAIMED}

    def _verify_acyclic(self, start_id: str) -> None:
        seen: Set[str] = set()
        cur: Optional[str] = start_id
        while cur is not None:
            if cur in seen:
                raise SnapshotDagError(f"Cycle detected involving snapshot {cur!r}")
            seen.add(cur)
            node = self._snapshots.get(cur)
            cur = node.parent_id if node else None

    def children_map(self) -> Dict[str, List[str]]:
        active = self._active_snapshots()
        children: Dict[str, List[str]] = {sid: [] for sid in active}
        for sid, node in active.items():
            if node.parent_id and node.parent_id in children:
                children[node.parent_id].append(sid)
        return children

    def depth_of(self, snap_id: str) -> int:
        if snap_id not in self._snapshots:
            raise SnapshotDagError(f"Unknown snapshot {snap_id!r}")
        depth = 0
        cur: Optional[str] = snap_id
        seen: Set[str] = set()
        while cur is not None:
            if cur in seen:
                raise SnapshotDagError(f"Cycle detected at {cur!r}")
            seen.add(cur)
            node = self._snapshots[cur]
            if node.parent_id is None or node.parent_id not in self._snapshots:
                break
            if self._snapshots[node.parent_id].state == SnapshotState.RECLAIMED:
                break
            depth += 1
            cur = node.parent_id
        return depth

    def refcounts(self, now: float) -> Dict[str, int]:
        """Compute reference count per active snapshot = live direct children + active leases + pin."""
        active = self._active_snapshots()
        counts: Dict[str, int] = {sid: 0 for sid in active}
        for node in active.values():
            if node.parent_id and node.parent_id in counts:
                counts[node.parent_id] += 1
            if self.policy.protect_pinned and node.pinned:
                counts[node.snap_id] += 1
        if self.policy.protect_active_leases:
            for lease in self._leases.values():
                if lease.is_active(now) and lease.snap_id in counts:
                    counts[lease.snap_id] += 1
        return counts

    def _keep_last_n_ids(self) -> Set[str]:
        if self.policy.keep_last_n <= 0:
            return set()
        by_vol: Dict[str, List[SnapshotNode]] = {}
        for node in self._active_snapshots().values():
            by_vol.setdefault(node.volume_id, []).append(node)
        kept: Set[str] = set()
        for nodes in by_vol.values():
            ordered = sorted(nodes, key=lambda n: (n.created_at, n.snap_id), reverse=True)
            for n in ordered[: self.policy.keep_last_n]:
                kept.add(n.snap_id)
        return kept

    def _eligible_for_expiry(self, node: SnapshotNode, now: float, keep_set: Set[str], active_leases: Set[str]) -> Tuple[bool, List[str]]:
        reasons: List[str] = []
        if self.policy.protect_pinned and node.pinned:
            reasons.append("pinned")
        if node.snap_id in keep_set:
            reasons.append("keep_last_n")
        if self.policy.protect_active_leases and node.snap_id in active_leases:
            reasons.append("active_lease")
        age = now - node.created_at
        if age < self.policy.max_age_seconds:
            reasons.append("within_max_age")
        return len(reasons) == 0, reasons

    def plan_gc(self, now: float) -> GcPlan:
        """Compute an iterative leaf-to-root garbage-collection plan without mutating state."""
        active = self._active_snapshots()
        keep_set = self._keep_last_n_ids()
        active_leased: Set[str] = {
            l.snap_id for l in self._leases.values() if l.is_active(now)
        }
        protected_reasons: Dict[str, List[str]] = {}
        expiry_candidates: Set[str] = set()

        for sid, node in active.items():
            ok, reasons = self._eligible_for_expiry(node, now, keep_set, active_leased)
            if ok:
                expiry_candidates.add(sid)
            else:
                protected_reasons[sid] = reasons

        # Simulate iterative leaf-to-root pruning using child reference counts
        sim_children = {sid: set(ch) for sid, ch in self.children_map().items()}
        reclaimable: List[str] = []
        removed: Set[str] = set()

        changed = True
        while changed:
            changed = False
            for sid in sorted(list(expiry_candidates - removed)):
                if len(sim_children[sid]) == 0:
                    removed.add(sid)
                    reclaimable.append(sid)
                    parent = active[sid].parent_id
                    if parent and parent in sim_children:
                        sim_children[parent].discard(sid)
                    changed = True

        blocked_ancestors: Dict[str, int] = {}
        for sid in sorted(expiry_candidates - removed):
            blocked_ancestors[sid] = len(sim_children[sid])

        rebase_candidates = sorted(
            sid for sid in active
            if sid not in removed and self.depth_of(sid) > self.policy.max_chain_depth
        )

        reclaimable_bytes = sum(active[sid].exclusive_bytes for sid in reclaimable)
        # Include shared_bytes of roots whose entire subtree is reclaimed
        for sid in reclaimable:
            node = active[sid]
            if node.parent_id is None or node.parent_id in removed:
                reclaimable_bytes += node.shared_bytes

        return GcPlan(
            now=now,
            reclaimable_ids=reclaimable,
            blocked_ancestors=blocked_ancestors,
            protected_reasons=protected_reasons,
            reclaimable_bytes=reclaimable_bytes,
            rebase_candidates=rebase_candidates,
        )

    def rebase_snapshot(self, snap_id: str) -> SnapshotNode:
        """Flatten a snapshot onto root by absorbing ancestor shared blocks and detaching parent."""
        if snap_id not in self._snapshots:
            raise SnapshotDagError(f"Unknown snapshot {snap_id!r}")
        node = self._snapshots[snap_id]
        if node.state == SnapshotState.RECLAIMED:
            raise SnapshotDagError(f"Cannot rebase reclaimed snapshot {snap_id!r}")
        if node.parent_id is None:
            return node
        # Fold ancestor shared blocks into this standalone base snapshot
        absorbed = 0
        cur = node.parent_id
        while cur is not None and cur in self._snapshots:
            anc = self._snapshots[cur]
            absorbed += anc.exclusive_bytes
            if anc.parent_id is None:
                absorbed += anc.shared_bytes
                break
            cur = anc.parent_id
        node.shared_bytes += absorbed
        node.parent_id = None
        return node

    def collect(self, now: float, dry_run: bool = False, rebase_deep_chains: bool = False) -> GcReport:
        """Execute (or preview) CoW snapshot reclamation and optional deep-chain rebasing."""
        rebased: List[str] = []
        plan = self.plan_gc(now)

        if not dry_run:
            if rebase_deep_chains:
                for sid in plan.rebase_candidates:
                    self.rebase_snapshot(sid)
                    rebased.append(sid)
                plan = self.plan_gc(now)

            for sid in plan.reclaimable_ids:
                self._snapshots[sid].state = SnapshotState.RECLAIMED

        active_after = [
            s for sid, s in self._active_snapshots().items()
            if not (dry_run and sid in plan.reclaimable_ids)
        ]
        retained_bytes = sum(s.total_bytes for s in active_after)
        max_depth = max((self.depth_of(s.snap_id) for s in active_after), default=0)

        return GcReport(
            now=now,
            dry_run=dry_run,
            reclaimed_ids=list(plan.reclaimable_ids),
            rebased_ids=rebased,
            freed_bytes=plan.reclaimable_bytes,
            retained_bytes=retained_bytes,
            retained_count=len(active_after),
            max_depth_after=max_depth,
            blocked_ancestors=plan.blocked_ancestors,
        )
