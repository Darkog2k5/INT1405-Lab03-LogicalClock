"""
Distributed process simulator with asynchronous message passing.
Tracks both Lamport Timestamps and Vector Clocks for every event.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from clocks import LamportClock, VectorClock


@dataclass(frozen=True)
class Message:
    """Asynchronous message in transit between two distributed processes."""

    msg_id: str
    sender: str
    receiver: str
    payload: str
    lamport_ts: int
    vector_clock: tuple[int, ...]


@dataclass(frozen=True)
class Event:
    """Single recorded event on a distributed process."""

    seq: int
    event_id: str
    process_id: str
    event_type: str  # "INTERNAL", "SEND", "RECEIVE"
    description: str
    lamport_ts: int
    vector_clock: tuple[int, ...]
    msg_id: Optional[str] = None
    peer_process: Optional[str] = None

    def vector_str(self) -> str:
        return "[" + ", ".join(str(x) for x in self.vector_clock) + "]"


class ProcessNode:
    """Represents a single process in the distributed system."""

    def __init__(self, process_id: str, index: int, num_processes: int) -> None:
        self.process_id = process_id
        self.index = index
        self.lamport = LamportClock()
        self.vector = VectorClock(num_processes=num_processes, process_index=index)
        self.local_counter = 0

    def next_event_id(self) -> str:
        self.local_counter += 1
        return f"{self.process_id}_e{self.local_counter}"


class DistributedSimulator:
    """
    Simulates asynchronous message passing among N distributed processes.
    Messages are placed in an in-flight buffer and delivered explicitly,
    allowing realistic network delays and out-of-order message arrival.
    """

    def __init__(self, process_ids: Sequence[str]) -> None:
        if len(process_ids) < 2:
            raise ValueError("Simulator requires at least 2 processes.")
        if len(set(process_ids)) != len(process_ids):
            raise ValueError("Process IDs must be unique.")

        self.process_ids: List[str] = list(process_ids)
        self.nodes: Dict[str, ProcessNode] = {
            pid: ProcessNode(pid, idx, len(process_ids))
            for idx, pid in enumerate(process_ids)
        }
        self._in_flight: Dict[str, Message] = {}
        self.events: List[Event] = []
        self._msg_counter: int = 0

    def _get_node(self, process_id: str) -> ProcessNode:
        if process_id not in self.nodes:
            raise KeyError(f"Unknown process: {process_id}")
        return self.nodes[process_id]

    def internal_event(self, process_id: str, description: str = "Local computation") -> Event:
        """Record an internal event on process_id."""
        node = self._get_node(process_id)
        l_ts = node.lamport.tick()
        v_ts = tuple(node.vector.tick())
        event = Event(
            seq=len(self.events) + 1,
            event_id=node.next_event_id(),
            process_id=process_id,
            event_type="INTERNAL",
            description=description,
            lamport_ts=l_ts,
            vector_clock=v_ts,
        )
        self.events.append(event)
        return event

    def send_message(
        self,
        sender_id: str,
        receiver_id: str,
        payload: str,
        msg_id: Optional[str] = None,
    ) -> tuple[Event, Message]:
        """Record a SEND event on sender_id and enqueue the message in flight."""
        if sender_id == receiver_id:
            raise ValueError("Sender and receiver must be distinct processes.")
        sender = self._get_node(sender_id)
        self._get_node(receiver_id)  # Validate receiver exists

        self._msg_counter += 1
        actual_msg_id = msg_id or f"m{self._msg_counter}"
        if actual_msg_id in self._in_flight:
            raise ValueError(f"Duplicate in-flight message id: {actual_msg_id}")

        l_ts = sender.lamport.on_send()
        v_ts = tuple(sender.vector.on_send())

        msg = Message(
            msg_id=actual_msg_id,
            sender=sender_id,
            receiver=receiver_id,
            payload=payload,
            lamport_ts=l_ts,
            vector_clock=v_ts,
        )
        self._in_flight[actual_msg_id] = msg

        event = Event(
            seq=len(self.events) + 1,
            event_id=sender.next_event_id(),
            process_id=sender_id,
            event_type="SEND",
            description=f"Send {actual_msg_id} -> {receiver_id} ({payload})",
            lamport_ts=l_ts,
            vector_clock=v_ts,
            msg_id=actual_msg_id,
            peer_process=receiver_id,
        )
        self.events.append(event)
        return event, msg

    def receive_message(self, msg_id: str) -> Event:
        """Deliver an in-flight message to its receiver and record a RECEIVE event."""
        if msg_id not in self._in_flight:
            raise KeyError(f"Message '{msg_id}' is not in flight or already delivered.")

        msg = self._in_flight.pop(msg_id)
        receiver = self._get_node(msg.receiver)

        l_ts = receiver.lamport.on_receive(msg.lamport_ts)
        v_ts = tuple(receiver.vector.on_receive(msg.vector_clock))

        event = Event(
            seq=len(self.events) + 1,
            event_id=receiver.next_event_id(),
            process_id=msg.receiver,
            event_type="RECEIVE",
            description=f"Recv {msg.msg_id} <- {msg.sender} ({msg.payload})",
            lamport_ts=l_ts,
            vector_clock=v_ts,
            msg_id=msg.msg_id,
            peer_process=msg.sender,
        )
        self.events.append(event)
        return event

    def pending_messages(self) -> List[Message]:
        """Return messages currently in flight."""
        return list(self._in_flight.values())

    def format_trace_table(self) -> str:
        """Format all recorded events as a clean ASCII table."""
        vec_header = f"Vector ({','.join(self.process_ids)})"
        headers = ("#", "Event ID", "Proc", "Type", "Lamport", vec_header, "Description")

        rows = [
            (
                str(e.seq),
                e.event_id,
                e.process_id,
                e.event_type,
                str(e.lamport_ts),
                e.vector_str(),
                e.description,
            )
            for e in self.events
        ]

        widths = [
            max(len(headers[i]), *(len(r[i]) for r in rows)) if rows else len(headers[i])
            for i in range(len(headers))
        ]

        sep = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
        header_line = (
            "| " + " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))) + " |"
        )

        lines = [sep, header_line, sep]
        for r in rows:
            line = "| " + " | ".join(r[i].ljust(widths[i]) for i in range(len(r))) + " |"
            lines.append(line)
        lines.append(sep)
        return "\n".join(lines)

    def save_trace_log(self, file_path: Path, extra_sections: Sequence[str] = ()) -> None:
        """Write the formatted trace and optional analysis sections to disk."""
        file_path.parent.mkdir(parents=True, exist_ok=True)
        content_parts = [
            "=== LOGICAL CLOCK SIMULATOR — EVENT TRACE LOG ===",
            f"Processes: {', '.join(self.process_ids)}",
            f"Total events: {len(self.events)}",
            "",
            self.format_trace_table(),
        ]
        for section in extra_sections:
            content_parts.append("")
            content_parts.append(section)
        file_path.write_text("\n".join(content_parts) + "\n", encoding="utf-8")
