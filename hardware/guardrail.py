from dataclasses import dataclass, field
from typing import Literal


@dataclass(frozen=True, slots=True)
class ClinicalAlert:
    severity: Literal["CRITICAL", "WARNING"]
    condition: str
    t_mono_us: int
    evidence: dict


@dataclass
class ClinicalSafetyGuardrail:
    """Deterministic physiological threshold & Signal Quality Index (SQI) gate."""

    min_sqi: float = 0.85
    persistence_us: int = 3_000_000  # 3.0 seconds sustained breach required
    hr_high_bpm: int = 160
    hr_low_bpm: int = 40
    spo2_low_pct: int = 88
    asystole_limit_us: int = 3_000_000

    _hr_breach_start_us: int | None = None
    _spo2_breach_start_us: int | None = None
    _last_r_peak_us: int | None = None
    _active_alerts: dict[str, ClinicalAlert] = field(default_factory=dict)

    def reset(self) -> None:
        self._hr_breach_start_us = None
        self._spo2_breach_start_us = None
        self._last_r_peak_us = None
        self._active_alerts.clear()

    def record_r_peak(self, t_mono_us: int) -> None:
        self._last_r_peak_us = t_mono_us

    def evaluate(
        self,
        t_mono_us: int,
        hr_bpm: int,
        spo2_pct: int,
        sqi: float,
    ) -> list[ClinicalAlert]:
        """Evaluates current vitals against deterministic safety boundaries."""
        # Gate out low-confidence / motion-artifact signals (Brief Section 10)
        if sqi <= self.min_sqi:
            self._hr_breach_start_us = None
            self._spo2_breach_start_us = None
            return list(self._active_alerts.values())

        # 1. Heart Rate check (< 40 or > 160 bpm for > 3s)
        if hr_bpm > self.hr_high_bpm or hr_bpm < self.hr_low_bpm:
            if self._hr_breach_start_us is None:
                self._hr_breach_start_us = t_mono_us
            elif (t_mono_us - self._hr_breach_start_us) >= self.persistence_us:
                label = "Extreme Tachycardia" if hr_bpm > self.hr_high_bpm else "Severe Bradycardia"
                self._active_alerts["hr"] = ClinicalAlert(
                    severity="CRITICAL",
                    condition=f"{label} ({hr_bpm} bpm)",
                    t_mono_us=t_mono_us,
                    evidence={"hr_bpm": hr_bpm, "sqi": round(sqi, 3)},
                )
        else:
            self._hr_breach_start_us = None
            self._active_alerts.pop("hr", None)

        # 2. SpO2 check (< 88% for > 3s)
        if spo2_pct < self.spo2_low_pct:
            if self._spo2_breach_start_us is None:
                self._spo2_breach_start_us = t_mono_us
            elif (t_mono_us - self._spo2_breach_start_us) >= self.persistence_us:
                self._active_alerts["spo2"] = ClinicalAlert(
                    severity="CRITICAL",
                    condition=f"Acute Hypoxemia (SpO2 {spo2_pct}%)",
                    t_mono_us=t_mono_us,
                    evidence={"spo2_pct": spo2_pct, "sqi": round(sqi, 3)},
                )
        else:
            self._spo2_breach_start_us = None
            self._active_alerts.pop("spo2", None)

        # 3. Asystolic pause check (> 3.0s since last QRS peak)
        if self._last_r_peak_us is not None:
            pause_us = t_mono_us - self._last_r_peak_us
            if pause_us >= self.asystole_limit_us:
                self._active_alerts["asystole"] = ClinicalAlert(
                    severity="CRITICAL",
                    condition=f"Asystolic Pause ({pause_us / 1_000_000:.1f}s)",
                    t_mono_us=t_mono_us,
                    evidence={"pause_ms": pause_us // 1000, "sqi": round(sqi, 3)},
                )
            else:
                self._active_alerts.pop("asystole", None)

        return list(self._active_alerts.values())