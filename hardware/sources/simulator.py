import asyncio
import math
from typing import Literal

from clock import now_mono_us
from guardrail import ClinicalSafetyGuardrail
from ring_buffer import CircularTelemetryBuffer
from sources.base import DeviceInfo, DeviceSource, VitalsSnapshot

ScenarioName = Literal[
    "normal",
    "svt_episode",
    "hypertensive_bp",
    "critical_alarm",
    "motion_artifact",
]


def synthesize_ecg_mv(t_sec: float, hr_bpm: int, noisy: bool = False) -> tuple[float, bool]:
    """Synthesizes a 130 Hz single-lead P-QRS-T voltage (mV) and flags R-peak crossings."""
    period = 60.0 / max(hr_bpm, 25)
    phase = (t_sec % period) / period

    p = 0.12 * math.exp(-((phase - 0.16) ** 2) / (2 * 0.018**2))
    q = -0.15 * math.exp(-((phase - 0.30) ** 2) / (2 * 0.006**2))
    r = 1.15 * math.exp(-((phase - 0.32) ** 2) / (2 * 0.007**2))
    s = -0.25 * math.exp(-((phase - 0.34) ** 2) / (2 * 0.007**2))
    t = 0.28 * math.exp(-((phase - 0.56) ** 2) / (2 * 0.032**2))

    mv = p + q + r + s + t
    if noisy:
        mv += 0.85 * math.sin(2 * math.pi * 17.0 * t_sec) + 0.35 * math.cos(2 * math.pi * 43.0 * t_sec)

    is_r_peak = abs(phase - 0.32) < (0.5 / (130.0 * period))
    return round(mv, 4), is_r_peak


class SimulatedDeviceSource(DeviceSource):
    """Dual-stream baseline/anomaly simulator matching the ClinicAVT 2.0 COTS shopping list."""

    def __init__(
        self,
        ecg_buffer: CircularTelemetryBuffer,
        spo2_buffer: CircularTelemetryBuffer,
        guardrail: ClinicalSafetyGuardrail,
    ) -> None:
        self._ecg_buffer = ecg_buffer
        self._spo2_buffer = spo2_buffer
        self._guardrail = guardrail
        self._task: asyncio.Task | None = None
        self._running = False

        self.scenario: ScenarioName = "normal"
        self.hr_bpm: int = 72
        self.spo2_pct: int = 98
        self.bp_sys: int = 122
        self.bp_dia: int = 78
        self.sqi: float = 0.97

    def set_scenario(self, scenario: ScenarioName) -> None:
        self.scenario = scenario
        self._guardrail.reset()
        if scenario == "normal":
            self.hr_bpm, self.spo2_pct, self.bp_sys, self.bp_dia, self.sqi = 72, 98, 122, 78, 0.97
        elif scenario == "svt_episode":
            # Matches Arthur Pendelton walkthrough: 148 bpm SVT, normal SpO2 (97%)
            self.hr_bpm, self.spo2_pct, self.sqi = 148, 97, 0.95
        elif scenario == "hypertensive_bp":
            self.hr_bpm, self.spo2_pct, self.bp_sys, self.bp_dia, self.sqi = 84, 98, 162, 96, 0.96
        elif scenario == "critical_alarm":
            # Breaches >160 bpm deterministic safety threshold
            self.hr_bpm, self.spo2_pct, self.sqi = 172, 94, 0.94
        elif scenario == "motion_artifact":
            # High apparent HR but poor SQI (0.30) -> guardrail must suppress alarm
            self.hr_bpm, self.spo2_pct, self.sqi = 185, 97, 0.30

    def seed_retrospective_svt(self, minutes_ago: float = 4.0, duration_sec: int = 45) -> int:
        """Backfills a historical 148 bpm SVT strip into the ring buffer for retrospective query demos."""
        now_us = now_mono_us()
        start_us = now_us - int(minutes_ago * 60 * 1_000_000)
        dt_us = int(1_000_000 / 130.0)
        count = duration_sec * 130
        for i in range(count):
            t_us = start_us + (i * dt_us)
            mv, _ = synthesize_ecg_mv(i / 130.0, hr_bpm=148, noisy=False)
            self._ecg_buffer.append(t_us, mv, sqi=0.96)
        return start_us

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._stream_loop())

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _stream_loop(self) -> None:
        dt = 1.0 / 130.0
        t_sec = 0.0
        tick = 0
        while self._running:
            t_us = now_mono_us()
            noisy = self.scenario == "motion_artifact"
            mv, is_r_peak = synthesize_ecg_mv(t_sec, self.hr_bpm, noisy=noisy)
            self._ecg_buffer.append(t_us, mv, sqi=self.sqi)

            if is_r_peak and not noisy:
                self._guardrail.record_r_peak(t_us)

            # 1 Hz SpO2 stream & guardrail check
            if tick % 130 == 0:
                self._spo2_buffer.append(t_us, float(self.spo2_pct), sqi=self.sqi)
                self._guardrail.evaluate(t_us, self.hr_bpm, self.spo2_pct, self.sqi)

            tick += 1
            t_sec += dt
            await asyncio.sleep(dt)

    def get_registry(self) -> list[DeviceInfo]:
        return [
            DeviceInfo("polar-h10", "Polar H10 ECG Strap", "BLE GATT 0x180D", 94, self.sqi, True),
            DeviceInfo("omron-evolv", "Omron Evolv BP Cuff", "BLE GATT 0x1810", 88, 1.0, True),
            DeviceInfo("littmann-core", "Littmann CORE Stethoscope", "USB UAC / BLE", 91, 0.96, True),
            DeviceInfo("contec-spo2", "Pulse Oximeter (Simulated)", "BLE GATT 0x1822", 85, self.sqi, True),
        ]

    def get_latest_vitals(self) -> VitalsSnapshot:
        return VitalsSnapshot(
            t_mono_us=now_mono_us(),
            hr_bpm=self.hr_bpm,
            spo2_pct=self.spo2_pct,
            bp_sys=self.bp_sys,
            bp_dia=self.bp_dia,
            sqi=self.sqi,
        )

    async def trigger_reading(
        self, device_type: Literal["blood_pressure", "stethoscope"]
    ) -> dict:
        t_us = now_mono_us()
        if device_type == "blood_pressure":
            if self.scenario == "hypertensive_bp":
                self.bp_sys, self.bp_dia = 162, 96
            else:
                self.bp_sys, self.bp_dia = 122, 78
            map_val = round(self.bp_dia + (self.bp_sys - self.bp_dia) / 3.0)
            return {
                "device": "Omron Evolv",
                "BP_sys": self.bp_sys,
                "BP_dia": self.bp_dia,
                "MAP": map_val,
                "t_mono_us": t_us,
            }

        finding = (
            "S1/S2 heart sounds distinct; no systolic murmur detected"
            if self.scenario == "normal"
            else "Grade II mid-systolic murmur detected on spectral envelope"
        )
        return {
            "device": "Littmann CORE Digital Stethoscope",
            "sample_rate_hz": 4000,
            "finding": finding,
            "t_mono_us": t_us,
        }