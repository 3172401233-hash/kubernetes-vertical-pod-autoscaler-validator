"""Append-only deterministic trace recorder."""

from __future__ import annotations

import json
from collections import Counter, deque
from pathlib import Path
from typing import Any, TextIO

from .clock import VirtualClock


class TraceRecorder:
    def __init__(self, clock: VirtualClock, path: str | Path | None = None, recent_limit: int = 500) -> None:
        self.clock = clock
        self.path = Path(path) if path else None
        self.recent: deque[dict[str, Any]] = deque(maxlen=recent_limit)
        self.counts: Counter[str] = Counter()
        self.sequence = 0
        self._handle: TextIO | None = None

    def open(self) -> "TraceRecorder":
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._handle = self.path.open("w", encoding="utf-8")
        return self

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def __enter__(self) -> "TraceRecorder":
        return self.open()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def record(self, event_type: str, **payload: Any) -> dict[str, Any]:
        self.sequence += 1
        event = {
            "seq": self.sequence,
            "at_ms": self.clock.now_ms,
            "type": event_type,
            **payload,
        }
        self.recent.append(event)
        self.counts[event_type] += 1
        if self._handle is not None:
            self._handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
            self._handle.flush()
        return event

    def recent_events(self, limit: int = 50) -> list[dict[str, Any]]:
        return list(self.recent)[-limit:]

    def summary(self) -> dict[str, Any]:
        return {"sequence": self.sequence, "counts": dict(self.counts), "recent": list(self.recent)}
