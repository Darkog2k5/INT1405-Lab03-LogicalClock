"""
CLI entry point for INT1405 Lab 03 — Logical Clock Simulator.
Runs a 3-process asynchronous distributed scenario, prints the event trace
and causal/conflict analysis, and saves logs/event_trace.txt.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from analyzer import CausalAnalyzer
from simulator import DistributedSimulator


def run_default_scenario() -> DistributedSimulator:
    """
    3-process (P1, P2, P3) asynchronous message-passing scenario.
    Includes internal events, causal message chains, and delayed/out-of-order
    delivery to clearly demonstrate:
      - Lamport timestamp rules (internal, send, receive)
      - Vector clock merge rules
      - Happens-Before (->) vs Concurrent / Conflict (||)
      - Lamport false-ordering cases where L(a) < L(b) yet a || b
    """
    sim = DistributedSimulator(["P1", "P2", "P3"])

    # Step 1-2: P1 internal event, then sends m1 to P2
    sim.internal_event("P1", "Init local state")
    sim.send_message("P1", "P2", "sync_req", msg_id="m1")

    # Step 3-4: P3 runs independently (concurrent with P1) and sends m2 to P2
    sim.internal_event("P3", "Local sensor read")
    sim.send_message("P3", "P2", "telemetry_batch", msg_id="m2")

    # Step 5: P2 receives m1 from P1 (m2 is still in flight — network delay)
    sim.receive_message("m1")

    # Step 6: P2 sends m3 to P3 before receiving m2
    sim.send_message("P2", "P3", "ack_and_config", msg_id="m3")

    # Step 7: P1 does another internal event (concurrent with P2 & P3)
    sim.internal_event("P1", "Flush write-ahead log")

    # Step 8: P3 receives m3 from P2
    sim.receive_message("m3")

    # Step 9: P2 finally receives delayed m2 from P3
    sim.receive_message("m2")

    # Step 10: P2 sends m4 back to P1
    sim.send_message("P2", "P1", "commit_notice", msg_id="m4")

    # Step 11: P3 performs a final internal event (concurrent with m4 & P1 recv)
    sim.internal_event("P3", "Archive snapshot")

    # Step 12: P1 receives m4 from P2
    sim.receive_message("m4")

    return sim


def main() -> None:
    parser = argparse.ArgumentParser(
        description="INT1405 Lab 03 — Lamport & Vector Clock Simulator"
    )
    parser.add_argument(
        "--mode",
        choices=("trace", "conflict", "all"),
        default="all",
        help="Output mode: 'trace' (event table), 'conflict' (causal analysis), or 'all'.",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path(__file__).resolve().parent / "logs" / "event_trace.txt",
        help="Path to save the full trace and analysis log.",
    )
    args = parser.parse_args()

    sim = run_default_scenario()
    analyzer = CausalAnalyzer(sim.events)

    trace_output = (
        "=== LOGICAL CLOCK SIMULATOR (Lamport Timestamps & Vector Clocks) ===\n"
        f"Processes: {', '.join(sim.process_ids)} | Total events: {len(sim.events)}\n\n"
        + sim.format_trace_table()
    )
    analysis_output = analyzer.format_analysis_report()

    # Always save the complete log file
    sim.save_trace_log(args.log_file, extra_sections=[analysis_output])

    if args.mode in ("trace", "all"):
        print(trace_output)
        if args.mode == "all":
            print()

    if args.mode in ("conflict", "all"):
        print(analysis_output)

    print(f"\n[Saved full event trace log to: {args.log_file}]")


if __name__ == "__main__":
    main()
