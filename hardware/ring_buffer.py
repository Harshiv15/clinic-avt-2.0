from collections import deque
from dataclasses import dataclass
import threading


@dataclass(frozen=True, slots=True)
class TelemetrySample:
    t_mono_us: int
    value: float
    sqi: float


class CircularTelemetryBuffer:
    """Fixed-capacity rolling ring buffer for time-stamped physiological telemetry."""

    def __init__(self, sample_rate_hz: float, retention_seconds: int = 3600) -> None:
        self.sample_rate_hz = sample_rate_hz
        maxlen = max(1, int(sample_rate_hz * retention_seconds))
        self._buffer: deque[TelemetrySample] = deque(maxlen=maxlen)
        self._lock = threading.Lock()

    def append(self, t_mono_us: int, value: float, sqi: float = 1.0) -> None:
        with self._lock:
            self._buffer.append(TelemetrySample(t_mono_us=t_mono_us, value=value, sqi=sqi))

    def extend(self, samples: list[TelemetrySample]) -> None:
        with self._lock:
            self._buffer.extend(samples)

    def latest_n(self, count: int) -> list[TelemetrySample]:
        with self._lock:
            if count <= 0:
                return []
            return list(self._buffer)[-count:]

    def query_window(self, start_time_us: int, duration_seconds: int) -> list[TelemetrySample]:
        """Extracts all samples within [start_time_us, start_time_us + duration_seconds]."""
        end_time_us = start_time_us + (duration_seconds * 1_000_000)
        with self._lock:
            return [
                s for s in self._buffer
                if start_time_us <= s.t_mono_us <= end_time_us
            ]

    def __len__(self) -> int:
        with self._lock:
            return len(self._buffer)