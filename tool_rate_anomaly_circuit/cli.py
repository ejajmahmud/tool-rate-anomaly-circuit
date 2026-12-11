"""CLI for Tool Rate Anomaly Circuit."""
import argparse
import json
from typing import Any, Dict, List, Optional
from .core import AnomalyPolicy, CircuitOpenError, ToolCircuitBreaker


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Evaluate tool-call sequences with sliding-window anomaly circuit breaker")
    parser.add_argument("--file", help="Path to JSON list of call events {session, tool, args, ok, error_code, bytes_out}")
    parser.add_argument("--max-calls", type=int, default=10, help="Max calls per 60s window")
    parser.add_argument("--repeat-errors", type=int, default=3, help="Repeat identical error trip threshold")
    args = parser.parse_args(argv)

    policy = AnomalyPolicy(max_calls_per_window=args.max_calls, repeat_error_threshold=args.repeat_errors)
    breaker = ToolCircuitBreaker(policy)

    if args.file:
        with open(args.file, "r", encoding="utf-8") as fh:
            events: List[Dict[str, Any]] = json.load(fh)
    else:
        events = [
            {"session": "s1", "tool": "db_query", "args": {"q": "SELECT 1"}, "ok": False, "error_code": "TIMEOUT", "bytes_out": 120},
            {"session": "s1", "tool": "db_query", "args": {"q": "SELECT 1"}, "ok": False, "error_code": "TIMEOUT", "bytes_out": 120},
            {"session": "s1", "tool": "db_query", "args": {"q": "SELECT 1"}, "ok": False, "error_code": "TIMEOUT", "bytes_out": 120},
            {"session": "s1", "tool": "db_query", "args": {"q": "SELECT 1"}, "ok": True, "error_code": None, "bytes_out": 120},
        ]

    trace: List[Dict[str, Any]] = []
    for idx, ev in enumerate(events):
        sess = str(ev.get("session", "default"))
        tool = str(ev.get("tool", "unknown"))
        call_args = ev.get("args")
        try:
            breaker.allow_call(sess, tool, call_args)
            snap = breaker.record_outcome(
                sess,
                tool,
                call_args,
                ok=bool(ev.get("ok", True)),
                error_code=ev.get("error_code"),
                bytes_out=int(ev.get("bytes_out", 0)),
            )
            trace.append({"step": idx, "blocked": False, "state": snap.state.value, "tripReason": snap.trip_reason})
        except CircuitOpenError as exc:
            trace.append({"step": idx, "blocked": True, "state": "open", "tripReason": exc.reason})

    print(json.dumps({"steps": trace}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
