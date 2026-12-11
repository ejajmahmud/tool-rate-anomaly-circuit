"""Tool Rate Anomaly Circuit: sliding-window velocity, loop, and exfiltration circuit breaker."""
from .core import (
    AnomalyPolicy,
    CircuitOpenError,
    CircuitSnapshot,
    CircuitState,
    ToolCircuitBreaker,
)

__version__ = "0.1.0"
__all__ = [
    "AnomalyPolicy",
    "CircuitOpenError",
    "CircuitSnapshot",
    "CircuitState",
    "ToolCircuitBreaker",
]
