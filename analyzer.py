"""
Causal relationship and concurrent-event (conflict) analyzer.
Compares every pair of events using Vector Clocks and contrasts
the results with Lamport Timestamps.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Sequence

from clocks import VectorClock
from simulator import Event


@dataclass(frozen=True)
class PairRelation:
    """Pairwise causal comparison between two distinct events."""

    event_a: Event
    event_b: Event
    relation: str  # "HAPPENS_BEFORE" (a -> b), "HAPPENS_AFTER" (b -> a), "CONCURRENT" (a || b)

    @property
    def lamport_false_order(self) -> bool:
        """
        True when events are actually concurrent (a || b), yet their Lamport
        timestamps are strictly ordered (L(a) != L(b)). This demonstrates why
        L(a) < L(b) does NOT imply a -> b.
        """
        return self.relation == "CONCURRENT" and self.event_a.lamport_ts != self.event_b.lamport_ts


class CausalAnalyzer:
    """Analyzes Happens-Before (->) and Concurrent (||) relationships."""

    def __init__(self, events: Sequence[Event]) -> None:
        self.events: List[Event] = list(events)
        self.relations: List[PairRelation] = self._compute_all_pairs()

    def _compute_all_pairs(self) -> List[PairRelation]:
        result: List[PairRelation] = []
        n = len(self.events)
        for i in range(n):
            for j in range(i + 1, n):
                a = self.events[i]
                b = self.events[j]
                cmp_res = VectorClock.compare(a.vector_clock, b.vector_clock)
                if cmp_res == "BEFORE":
                    rel = "HAPPENS_BEFORE"
                elif cmp_res == "AFTER":
                    rel = "HAPPENS_AFTER"
                elif cmp_res == "CONCURRENT":
                    rel = "CONCURRENT"
                else:
                    # Distinct events in a valid run never have identical vector clocks
                    rel = "EQUAL"
                result.append(PairRelation(event_a=a, event_b=b, relation=rel))
        return result

    def happens_before_pairs(self) -> List[PairRelation]:
        """Return all pairs where one event causally precedes the other."""
        return [
            r for r in self.relations if r.relation in ("HAPPENS_BEFORE", "HAPPENS_AFTER")
        ]

    def concurrent_pairs(self) -> List[PairRelation]:
        """Return all concurrent / conflicting event pairs (a || b)."""
        return [r for r in self.relations if r.relation == "CONCURRENT"]

    def lamport_false_order_pairs(self) -> List[PairRelation]:
        """
        Return concurrent pairs where L(a) < L(b) or L(b) < L(a),
        highlighting the limitation of scalar Lamport Clocks.
        """
        return [r for r in self.relations if r.lamport_false_order]

    def verify_lamport_clock_condition(self) -> bool:
        """
        Verify Lamport's Clock Condition:
        For every pair (a, b), if a -> b then L(a) < L(b).
        """
        for r in self.relations:
            if r.relation == "HAPPENS_BEFORE" and not (r.event_a.lamport_ts < r.event_b.lamport_ts):
                return False
            if r.relation == "HAPPENS_AFTER" and not (r.event_b.lamport_ts < r.event_a.lamport_ts):
                return False
        return True

    def format_analysis_report(self, max_hb_display: int = 12) -> str:
        """Format a structured report of causal relations and conflicts."""
        hb = self.happens_before_pairs()
        conc = self.concurrent_pairs()
        false_ord = self.lamport_false_order_pairs()
        clock_cond_ok = self.verify_lamport_clock_condition()

        lines: List[str] = [
            "=== CAUSAL & CONCURRENT EVENT ANALYSIS ===",
            f"Total event pairs evaluated : {len(self.relations)}",
            f"Happens-Before pairs (->)   : {len(hb)}",
            f"Concurrent / Conflict (||)  : {len(conc)}",
            f"Lamport False-Ordering cases: {len(false_ord)}  (L(a) < L(b) but a || b)",
            f"Lamport Clock Condition     : {'PASS (a -> b => L(a) < L(b))' if clock_cond_ok else 'FAIL'}",
            "",
            f"--- Sample Happens-Before Pairs (showing {min(len(hb), max_hb_display)} of {len(hb)}) ---",
        ]

        for r in hb[:max_hb_display]:
            if r.relation == "HAPPENS_BEFORE":
                first, second = r.event_a, r.event_b
            else:
                first, second = r.event_b, r.event_a
            lines.append(
                f"  {first.event_id:<6} -> {second.event_id:<6} | "
                f"L: {first.lamport_ts} < {second.lamport_ts} | "
                f"V: {first.vector_str()} < {second.vector_str()}"
            )

        lines.append("")
        lines.append(f"--- All Concurrent / Conflicting Pairs ({len(conc)} pairs) ---")
        if not conc:
            lines.append("  (None)")
        else:
            for r in conc:
                a, b = r.event_a, r.event_b
                if a.lamport_ts < b.lamport_ts:
                    note = f"L({a.event_id})={a.lamport_ts} < L({b.event_id})={b.lamport_ts} [Lamport false order!]"
                elif b.lamport_ts < a.lamport_ts:
                    note = f"L({b.event_id})={b.lamport_ts} < L({a.event_id})={a.lamport_ts} [Lamport false order!]"
                else:
                    note = f"L({a.event_id})=L({b.event_id})={a.lamport_ts} [Same Lamport ts]"
                lines.append(
                    f"  {a.event_id:<6} || {b.event_id:<6} | "
                    f"V: {a.vector_str()} vs {b.vector_str()} | {note}"
                )

        return "\n".join(lines)
