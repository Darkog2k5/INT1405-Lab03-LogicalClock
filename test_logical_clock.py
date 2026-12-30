"""
Unit tests for INT1405 Lab 03 — Logical Clock Simulator.
Covers:
  1. Lamport clock increment rules (internal, send, receive)
  2. Vector clock merge accuracy
  3. Happens-Before (->) & Concurrent/Conflict (||) detection
  4. Lamport false-ordering detection (L(a) < L(b) yet a || b)
  5. Asynchronous out-of-order message delivery & log persistence
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from analyzer import CausalAnalyzer
from clocks import LamportClock, VectorClock
from main import run_default_scenario
from simulator import DistributedSimulator


class TestLamportClock(unittest.TestCase):
    def test_internal_and_send_increment(self) -> None:
        clk = LamportClock()
        self.assertEqual(clk.time, 0)
        self.assertEqual(clk.tick(), 1)
        self.assertEqual(clk.on_send(), 2)
        self.assertEqual(clk.time, 2)

    def test_receive_rule_max_plus_one(self) -> None:
        clk = LamportClock(initial=2)
        # Remote timestamp > local timestamp: max(2, 7) + 1 = 8
        self.assertEqual(clk.on_receive(7), 8)
        # Remote timestamp < local timestamp: max(8, 3) + 1 = 9
        self.assertEqual(clk.on_receive(3), 9)
        # Remote timestamp == local timestamp: max(9, 9) + 1 = 10
        self.assertEqual(clk.on_receive(9), 10)

    def test_negative_values_rejected(self) -> None:
        with self.assertRaises(ValueError):
            LamportClock(initial=-1)
        clk = LamportClock()
        with self.assertRaises(ValueError):
            clk.on_receive(-5)


class TestVectorClock(unittest.TestCase):
    def test_internal_and_send_rules(self) -> None:
        vc = VectorClock(num_processes=3, process_index=1)
        self.assertEqual(vc.vector, [0, 0, 0])
        self.assertEqual(vc.tick(), [0, 1, 0])
        sent = vc.on_send()
        self.assertEqual(sent, [0, 2, 0])
        # Ensure defensive copy (mutating returned list does not corrupt clock)
        sent[1] = 99
        self.assertEqual(vc.vector, [0, 2, 0])

    def test_receive_merge_and_increment(self) -> None:
        vc = VectorClock(num_processes=3, process_index=1)
        vc.tick()  # [0, 1, 0]
        merged = vc.on_receive([4, 0, 2])
        # Element-wise max -> [4, 1, 2], then self increment -> [4, 2, 2]
        self.assertEqual(merged, [4, 2, 2])

    def test_vector_comparison(self) -> None:
        self.assertEqual(VectorClock.compare([1, 2, 0], [1, 2, 0]), "EQUAL")
        self.assertEqual(VectorClock.compare([1, 2, 0], [1, 3, 1]), "BEFORE")
        self.assertEqual(VectorClock.compare([2, 2, 1], [1, 2, 0]), "AFTER")
        self.assertEqual(VectorClock.compare([2, 0, 1], [1, 2, 0]), "CONCURRENT")


class TestConflictDetection(unittest.TestCase):
    def test_lamport_false_ordering_detected(self) -> None:
        """
        P1 has 1 internal event: L=1, V=[1, 0]
        P2 has 3 internal events: e3 has L=3, V=[0, 3]
        Here L(P1_e1)=1 < L(P2_e3)=3, yet they are strictly concurrent (||).
        """
        sim = DistributedSimulator(["P1", "P2"])
        e_p1 = sim.internal_event("P1", "P1 step 1")
        sim.internal_event("P2", "P2 step 1")
        sim.internal_event("P2", "P2 step 2")
        e_p2 = sim.internal_event("P2", "P2 step 3")

        self.assertLess(e_p1.lamport_ts, e_p2.lamport_ts)
        self.assertEqual(VectorClock.compare(e_p1.vector_clock, e_p2.vector_clock), "CONCURRENT")

        analyzer = CausalAnalyzer(sim.events)
        false_orders = analyzer.lamport_false_order_pairs()
        pair_ids = {(r.event_a.event_id, r.event_b.event_id) for r in false_orders}
        self.assertIn(("P1_e1", "P2_e3"), pair_ids)
        self.assertTrue(analyzer.verify_lamport_clock_condition())

    def test_causal_transitivity_across_three_processes(self) -> None:
        """P1 -> P2 -> P3 implies P1_e1 -> P3_e1 transitively."""
        sim = DistributedSimulator(["P1", "P2", "P3"])
        e1, _ = sim.send_message("P1", "P2", "step1", msg_id="m1")
        sim.receive_message("m1")
        sim.send_message("P2", "P3", "step2", msg_id="m2")
        e4 = sim.receive_message("m2")

        self.assertEqual(VectorClock.compare(e1.vector_clock, e4.vector_clock), "BEFORE")
        self.assertLess(e1.lamport_ts, e4.lamport_ts)
        self.assertEqual(e4.vector_clock, (1, 2, 1))

    def test_default_scenario_and_log_output(self) -> None:
        sim = run_default_scenario()
        self.assertEqual(len(sim.events), 12)
        self.assertEqual(len(sim.pending_messages()), 0)

        analyzer = CausalAnalyzer(sim.events)
        self.assertTrue(analyzer.verify_lamport_clock_condition())
        self.assertGreater(len(analyzer.happens_before_pairs()), 0)
        self.assertGreater(len(analyzer.concurrent_pairs()), 0)
        self.assertGreater(len(analyzer.lamport_false_order_pairs()), 0)

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "event_trace.txt"
            sim.save_trace_log(log_path, extra_sections=[analyzer.format_analysis_report()])
            content = log_path.read_text(encoding="utf-8")
            self.assertIn("EVENT TRACE LOG", content)
            self.assertIn("CAUSAL & CONCURRENT EVENT ANALYSIS", content)


if __name__ == "__main__":
    unittest.main(verbosity=2)
