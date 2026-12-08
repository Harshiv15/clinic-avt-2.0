from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class DeviceInfo:
    device_id: str
    name: str
    protocol: str
    battery_pct: int
    sqi: float
    connected: bool


@dataclass(frozen=True, slots=True)
class VitalsSnapshot:
    t_mono_us: int
    hr_bpm: int
    spo2_pct: int
    bp_sys: int
    bp_dia: int
    sqi: float


class DeviceSource(ABC):
    """Abstract hardware/simulator contract for the Biomarkers Device Relay Engine."""

    @abstractmethod
    async def start(self) -> None:
        """Starts background telemetry ingestion into attached ring buffers."""

    @abstractmethod
    async def stop(self) -> None:
        """Gracefully stops telemetry ingestion."""

    @abstractmethod
    def get_registry(self) -> list[DeviceInfo]:
        """Returns active peripheral inventory, battery health, and SQI."""

    @abstractmethod
    def get_latest_vitals(self) -> VitalsSnapshot:
        """Returns the most recent physiological vitals snapshot."""

    @abstractmethod
    async def trigger_reading(
        self, device_type: Literal["blood_pressure", "stethoscope"]
    ) -> dict:
        """Triggers an on-demand NIBP cuff inflation or digital auscultation capture."""