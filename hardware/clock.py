import time


def now_mono_us() -> int:
    """Returns unsigned 64-bit monotonic timestamp in microseconds (T_mono)."""
    return time.monotonic_ns() // 1_000


def seconds_to_us(seconds: float) -> int:
    return int(seconds * 1_000_000)