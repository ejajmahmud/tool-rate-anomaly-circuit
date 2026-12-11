"""Sliding-window behavioral anomaly detector and 3-state circuit breaker for agent tools."""
import hashlib
import json
import math
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpenError(RuntimeError):
    """Raised when a tool circuit breaker is OPEN and blocks execution."""

    def __init__(self, key: str, reason: str, retry_after: float) -> None:
        self.key = key
        self.reason = reason
        self.retry_after = retry_after
        super().__init__(f"Circuit OPEN for '{key}' ({reason}); retry in {retry_after:.2f}s")


@dataclass(frozen=True)
class AnomalyPolicy:
    window_seconds: float = 60.0
    max_calls_per_window: int = 30
    repeat_call_threshold: int = 5
    repeat_error_threshold: int = 3
    consecutive_error_threshold: int = 5
    max_bytes_out_per_window: int = 512_000
    volume_spike_multiplier: float = 6.0
    min_baseline_samples: int = 5
    cooldown_seconds: float = 30.0
    half_open_probes: int = 2


@dataclass
class _Event:
    ts: float
    args_hash: str
    ok: bool
    error_code: Optional[str]
    bytes_out: int


@dataclass
class _BreakerChannel:
    state: CircuitState = CircuitState.CLOSED
    opened_at: float = 0.0
    trip_reason: str = ""
    half_open_successes: int = 0
    events: Deque[_Event] = field(default_factory=deque)
    consecutive_errors: int = 0
    consecutive_same_args: int = 0
    last_args_hash: Optional[str] = None
    consecutive_same_error: int = 0
    last_error_sig: Optional[Tuple[str, Optional[str]]] = None
    ewma_bytes_out: float = 0.0
    ewma_var_bytes_out: float = 0.0
    total_calls: int = 0
    total_trips: int = 0


@dataclass(frozen=True)
class CircuitSnapshot:
    session_id: str
    tool_name: str
    state: CircuitState
    calls_in_window: int
    bytes_out_in_window: int
    consecutive_errors: int
    trip_reason: str
    total_trips: int
    retry_after: float


def _hash_args(args: Any) -> str:
    try:
        serialized = json.dumps(args, sort_keys=True, separators=(",", ":"), default=str)
    except Exception:
        serialized = repr(args)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:16]


class ToolCircuitBreaker:
    """Monitors per-(session, tool) call velocity, retry loops, and payload volume spikes."""

    def __init__(
        self,
        policy: Optional[AnomalyPolicy] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self.policy = policy or AnomalyPolicy()
        self._clock = clock or time.monotonic
        self._channels: Dict[Tuple[str, str], _BreakerChannel] = {}

    def _get_channel(self, session_id: str, tool_name: str) -> _BreakerChannel:
        key = (session_id, tool_name)
        if key not in self._channels:
            self._channels[key] = _BreakerChannel()
        return self._channels[key]

    def _evict_old(self, ch: _BreakerChannel, now: float) -> None:
        cutoff = now - self.policy.window_seconds
        while ch.events and ch.events[0].ts < cutoff:
            ch.events.popleft()

    def _trip(self, ch: _BreakerChannel, now: float, reason: str) -> None:
        ch.state = CircuitState.OPEN
        ch.opened_at = now
        ch.trip_reason = reason
        ch.half_open_successes = 0
        ch.total_trips += 1

    def allow_call(
        self,
        session_id: str,
        tool_name: str,
        args: Any = None,
        estimated_bytes_out: int = 0,
    ) -> CircuitSnapshot:
        now = self._clock()
        ch = self._get_channel(session_id, tool_name)
        self._evict_old(ch, now)

        if ch.state == CircuitState.OPEN:
            elapsed = now - ch.opened_at
            if elapsed >= self.policy.cooldown_seconds:
                ch.state = CircuitState.HALF_OPEN
                ch.half_open_successes = 0
            else:
                retry_after = max(0.0, self.policy.cooldown_seconds - elapsed)
                raise CircuitOpenError(f"{session_id}:{tool_name}", ch.trip_reason, retry_after)

        # Pre-flight checks before invoking tool
        if len(ch.events) >= self.policy.max_calls_per_window:
            self._trip(ch, now, f"VELOCITY_LIMIT_EXCEEDED ({len(ch.events)}/{self.policy.max_calls_per_window})")
            raise CircuitOpenError(f"{session_id}:{tool_name}", ch.trip_reason, self.policy.cooldown_seconds)

        window_bytes = sum(e.bytes_out for e in ch.events)
        if window_bytes + estimated_bytes_out > self.policy.max_bytes_out_per_window:
            self._trip(ch, now, f"WINDOW_BYTES_CAP_EXCEEDED ({window_bytes + estimated_bytes_out}B)")
            raise CircuitOpenError(f"{session_id}:{tool_name}", ch.trip_reason, self.policy.cooldown_seconds)

        if args is not None:
            ah = _hash_args(args)
            if ah == ch.last_args_hash and ch.consecutive_same_args >= self.policy.repeat_call_threshold:
                self._trip(ch, now, f"IDENTICAL_CALL_LOOP ({ch.consecutive_same_args}x)")
                raise CircuitOpenError(f"{session_id}:{tool_name}", ch.trip_reason, self.policy.cooldown_seconds)

        return self.snapshot(session_id, tool_name)

    def record_outcome(
        self,
        session_id: str,
        tool_name: str,
        args: Any = None,
        ok: bool = True,
        error_code: Optional[str] = None,
        bytes_out: int = 0,
    ) -> CircuitSnapshot:
        if bytes_out < 0:
            raise ValueError("bytes_out cannot be negative")
        now = self._clock()
        ch = self._get_channel(session_id, tool_name)
        self._evict_old(ch, now)
        ah = _hash_args(args)
        ch.total_calls += 1

        # Update consecutive identical-argument counter
        if ah == ch.last_args_hash:
            ch.consecutive_same_args += 1
        else:
            ch.last_args_hash = ah
            ch.consecutive_same_args = 1

        # Update error-repeat counters
        if ok:
            ch.consecutive_errors = 0
            ch.consecutive_same_error = 0
            ch.last_error_sig = None
        else:
            ch.consecutive_errors += 1
            err_sig = (ah, error_code)
            if err_sig == ch.last_error_sig:
                ch.consecutive_same_error += 1
            else:
                ch.last_error_sig = err_sig
                ch.consecutive_same_error = 1

        # Check volume spike against EWMA baseline before updating EWMA
        spike_detected = False
        if ch.total_calls > self.policy.min_baseline_samples and ch.ewma_bytes_out > 0:
            std = math.sqrt(max(1.0, ch.ewma_var_bytes_out))
            threshold = max(
                ch.ewma_bytes_out * self.policy.volume_spike_multiplier,
                ch.ewma_bytes_out + 4.0 * std,
            )
            if bytes_out > threshold and bytes_out > 1024:
                spike_detected = True

        # Update EWMA mean and variance on non-spike baseline observations
        alpha = 0.25
        if ch.total_calls == 1:
            ch.ewma_bytes_out = float(bytes_out)
            ch.ewma_var_bytes_out = 0.0
        elif not spike_detected:
            diff = bytes_out - ch.ewma_bytes_out
            ch.ewma_bytes_out += alpha * diff
            ch.ewma_var_bytes_out = (1.0 - alpha) * (ch.ewma_var_bytes_out + alpha * diff * diff)

        ch.events.append(_Event(ts=now, args_hash=ah, ok=ok, error_code=error_code, bytes_out=bytes_out))
        window_bytes = sum(e.bytes_out for e in ch.events)

        # Half-open state transitions
        if ch.state == CircuitState.HALF_OPEN:
            if ok and not spike_detected:
                ch.half_open_successes += 1
                if ch.half_open_successes >= self.policy.half_open_probes:
                    ch.state = CircuitState.CLOSED
                    ch.trip_reason = ""
                    ch.consecutive_same_args = 0
            else:
                self._trip(ch, now, f"HALF_OPEN_PROBE_FAILED ({error_code or 'spike'})")
            return self.snapshot(session_id, tool_name)

        # Evaluate trip triggers in CLOSED state
        if spike_detected:
            self._trip(ch, now, f"EXFILTRATION_VOLUME_SPIKE ({bytes_out}B vs baseline {ch.ewma_bytes_out:.0f}B)")
        elif window_bytes > self.policy.max_bytes_out_per_window:
            self._trip(ch, now, f"WINDOW_BYTES_CAP_EXCEEDED ({window_bytes}B)")
        elif ch.consecutive_same_error >= self.policy.repeat_error_threshold:
            self._trip(ch, now, f"REPEATED_ERROR_LOOP ({ch.consecutive_same_error}x {error_code})")
        elif ch.consecutive_errors >= self.policy.consecutive_error_threshold:
            self._trip(ch, now, f"CONSECUTIVE_ERROR_BURST ({ch.consecutive_errors}x)")
        elif ch.consecutive_same_args >= self.policy.repeat_call_threshold:
            self._trip(ch, now, f"IDENTICAL_CALL_LOOP ({ch.consecutive_same_args}x)")
        elif len(ch.events) > self.policy.max_calls_per_window:
            self._trip(ch, now, f"VELOCITY_LIMIT_EXCEEDED ({len(ch.events)})")

        return self.snapshot(session_id, tool_name)

    def snapshot(self, session_id: str, tool_name: str) -> CircuitSnapshot:
        now = self._clock()
        ch = self._get_channel(session_id, tool_name)
        self._evict_old(ch, now)
        retry_after = 0.0
        if ch.state == CircuitState.OPEN:
            retry_after = max(0.0, self.policy.cooldown_seconds - (now - ch.opened_at))
        return CircuitSnapshot(
            session_id=session_id,
            tool_name=tool_name,
            state=ch.state,
            calls_in_window=len(ch.events),
            bytes_out_in_window=sum(e.bytes_out for e in ch.events),
            consecutive_errors=ch.consecutive_errors,
            trip_reason=ch.trip_reason,
            total_trips=ch.total_trips,
            retry_after=retry_after,
        )

    def reset(self, session_id: str, tool_name: str) -> None:
        self._channels.pop((session_id, tool_name), None)
