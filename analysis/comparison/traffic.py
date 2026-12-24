"""Trafik metrikleri: koşu başına CSV'yi okur, senaryo başına iki modu karşılaştırır."""
from __future__ import annotations

import csv
import math
import re
from dataclasses import dataclass
from pathlib import Path

from .errors import ComparisonError
from .metrics import (ADAPTIVE, FIXED, MODE_LABEL, MODES, Metric, ModeComparison, RunId,
                      ordered_scenarios)

# CSV'deki karşılaştırılan sütunlar. "İyileşme" yönü sütuna göre değişir.
TRAFFIC_METRICS = (
    Metric("avg_waiting_time_s", "Ortalama bekleme süresi", "sn", True, "bekleme_suresi"),
    Metric("avg_travel_time_s", "Ortalama yolculuk süresi", "sn", True, "yolculuk_suresi"),
    Metric("avg_queue_vehicles", "Ortalama kuyruk", "araç", True, "kuyruk"),
    Metric("avg_stops", "Araç başına ortalama duruş", "adet", True, "durus"),
    Metric("throughput_veh_per_h", "Geçen araç", "araç/sa", False, "gecen_arac"),
    Metric("avg_speed_mps", "Ortalama hız", "m/sn", False, "hiz"),
)


@dataclass(frozen=True)
class TrafficRun:
    """Tek koşunun trafik göstergeleri."""

    run: RunId
    values: dict[str, float]  # gösterge sütunu → değer
    teleports: float


class TrafficCsvReader:
    """Koşu başına trafik CSV'sini okur ve doğrular. Bozuk satır sessizce atlanmaz: hata verir."""

    _NUMERIC = ("teleports",) + tuple(m.column for m in TRAFFIC_METRICS)
    _REQUIRED = ("run_id", "scenario", "mode", "seed") + _NUMERIC

    def __init__(self, path: Path, runs_re: re.Pattern[str]) -> None:
        self._path = path
        self._runs_re = runs_re

    def read(self) -> list[TrafficRun]:
        if not self._path.is_file():
            raise ComparisonError(f"Trafik CSV'si bulunamadı: {self._path}")
        with self._path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            self._check_columns(reader.fieldnames or [])
            runs = [self._parse(line_no, raw) for line_no, raw in enumerate(reader, start=2)
                    if self._runs_re.search((raw["run_id"] or "").strip())]
        if not runs:
            raise ComparisonError(f"{self._path}: seçilen koşu deseniyle eşleşen satır yok")
        self._check_unique(runs)
        return runs

    def _check_columns(self, columns: list[str]) -> None:
        missing = [c for c in self._REQUIRED if c not in columns]
        if missing:
            raise ComparisonError(f"{self._path}: eksik sütun: {', '.join(missing)}")

    def _parse(self, line_no: int, raw: dict[str, str]) -> TrafficRun:
        where = f"{self._path}:{line_no}"
        try:
            run = RunId.parse(raw["run_id"].strip())
        except ValueError as exc:
            raise ComparisonError(f"{where}: {exc}") from None
        if (raw["mode"] or "").strip().lower() != run.mode or (raw["scenario"] or "").strip().upper() != run.scenario:
            raise ComparisonError(f"{where}: senaryo/mod sütunları koşu kimliğiyle uyuşmuyor ({run.text})")
        numbers = {column: self._number(where, column, raw[column]) for column in self._NUMERIC}
        return TrafficRun(run, numbers, numbers.pop("teleports"))

    @staticmethod
    def _number(where: str, column: str, text: str | None) -> float:
        try:
            value = float(text)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            raise ComparisonError(f"{where}: {column} sayı değil: {text!r}") from None
        if not math.isfinite(value) or value < 0:
            raise ComparisonError(f"{where}: {column} geçersiz: {value}")
        return value

    def _check_unique(self, runs: list[TrafficRun]) -> None:
        seen: dict[tuple[str, str, int], str] = {}
        for run in (r.run for r in runs):
            key = (run.scenario, run.mode, run.seed)
            if seen.get(key) == run.text:
                raise ComparisonError(f"{self._path}: {run.text} satırı iki kez var; CSV'yi düzeltin")
            if key in seen:
                raise ComparisonError(f"Aynı senaryo/mod/tohum iki kez var: {seen[key]} ve {run.text}. "
                                      "--kosular ile birini seçin.")
            seen[key] = run.text


class RunComparison(ModeComparison):
    """Tohum ortalamalarının karşılaştırması; CSV'de mod başına koşu sayısı da yazılır."""

    def count(self, mode: str) -> int:
        return len(self.values[mode])

    def _mode_columns(self, mode: str) -> dict[str, object]:
        return {f"{mode}_n": self.count(mode), **super()._mode_columns(mode)}


class TrafficComparison:
    """Senaryo × mod için tohum ortalaması ve adaptifin sabite göre yüzde değişimi."""

    def __init__(self, runs: list[TrafficRun]) -> None:
        self.runs = runs
        self.scenarios = ordered_scenarios(r.run.scenario for r in runs)
        self.rows = [self._compare(scenario, metric) for scenario in self.scenarios for metric in TRAFFIC_METRICS]
        self.warnings = [w for scenario in self.scenarios for w in self._check(scenario)]

    def group(self, scenario: str, mode: str) -> list[TrafficRun]:
        return [r for r in self.runs if r.run.scenario == scenario and r.run.mode == mode]

    def _compare(self, scenario: str, metric: Metric) -> RunComparison:
        return RunComparison(scenario, metric, {
            mode: [r.values[metric.column] for r in self.group(scenario, mode)] for mode in MODES})

    def _check(self, scenario: str) -> list[str]:
        """Karşılaştırmayı zayıflatan durumlar: eksik mod, farklı tohum, SUMO teleport."""
        groups = {mode: self.group(scenario, mode) for mode in MODES}
        warnings = [f"{scenario}: {MODE_LABEL[mode].lower()} koşu yok" for mode in MODES if not groups[mode]]
        seeds = {mode: sorted(r.run.seed for r in groups[mode]) for mode in MODES}
        if seeds[FIXED] != seeds[ADAPTIVE]:
            warnings.append(f"{scenario}: iki modun tohumları farklı "
                            f"(sabit {seeds[FIXED]}, adaptif {seeds[ADAPTIVE]})")
        teleports = {mode: sum(r.teleports for r in groups[mode]) for mode in MODES}
        if any(teleports.values()):
            warnings.append(f"{scenario}: SUMO teleport var "
                            f"(sabit {teleports[FIXED]:.0f}, adaptif {teleports[ADAPTIVE]:.0f})")
        return warnings
