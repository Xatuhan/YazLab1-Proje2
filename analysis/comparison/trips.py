"""Aynı araçlar: iki modda da yolculuğunu bitiren araçları SUMO tripinfo.xml'den eşleştirir."""
from __future__ import annotations

import math
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path

from .errors import ComparisonError
from .metrics import (ADAPTIVE, FIXED, MODES, Metric, ModeComparison, RunId, mean,
                      ordered_scenarios)

# Tanımlar simulation/traffic_metrics.py ile aynı: yolculuk = duration, bekleme = waitingTime,
# duruş = waitingCount, hız = routeLength / duration (yalnız duration > 0).
TRIP_METRICS = (
    Metric("travel", "Ortalama yolculuk süresi", "sn", True),
    Metric("waiting", "Ortalama bekleme süresi", "sn", True),
    Metric("stops", "Araç başına ortalama duruş", "adet", True),
    Metric("speed", "Ortalama hız", "m/sn", False),
)


@dataclass(frozen=True)
class Trip:
    """Yolculuğunu bitiren tek araç."""

    travel: float
    waiting: float
    stops: float
    route_length: float


class TripinfoReader:
    """tripinfo.xml → {araç kimliği: Trip}.

    Bozuk değer sessizce atlanmaz: dosya adı ve araç kimliğiyle durur. Python'un XML ayrıştırıcısı
    dış varlıkları çözmez; dosya yerel SUMO çıktısıdır, yine de boyutu sınırlanır.
    """

    MAX_BYTES = 200 * 1024 * 1024  # 1800 sn'lik koşuda ~0,2 MB; sınır bozuk/yanlış dosyaya karşı
    _FIELDS = ("duration", "waitingTime", "waitingCount", "routeLength")

    def read(self, path: Path) -> dict[str, Trip]:
        size = path.stat().st_size
        if size > self.MAX_BYTES:
            raise ComparisonError(f"{path}: dosya beklenenden büyük ({size} bayt)")
        trips: dict[str, Trip] = {}
        try:
            for _, elem in ET.iterparse(path, events=("end",)):
                if elem.tag != "tripinfo":
                    continue
                vehicle = elem.get("id") or ""
                trip = self._parse(path, vehicle, elem)
                if vehicle in trips:
                    raise ComparisonError(f"{path}: {vehicle!r} aracı iki kez var")
                trips[vehicle] = trip
                elem.clear()
        except ET.ParseError as exc:
            raise ComparisonError(f"{path}: XML okunamadı: {exc}") from None
        if not trips:
            raise ComparisonError(f"{path}: hiç <tripinfo> yok")
        return trips

    def _parse(self, path: Path, vehicle: str, elem: ET.Element) -> Trip:
        try:
            values = tuple(float(elem.get(name, "")) for name in self._FIELDS)
        except ValueError:
            raise ComparisonError(f"{path}: {vehicle!r} aracında sayı olmayan değer") from None
        if not vehicle or not all(math.isfinite(v) and v >= 0 for v in values):
            raise ComparisonError(f"{path}: {vehicle!r} aracında geçersiz değer: {values}")
        return Trip(*values)


def trip_means(trips: list[Trip]) -> dict[str, float]:
    """TRIP_METRICS sütunları için ortalamalar; araç yoksa nan."""
    return {
        "travel": mean([t.travel for t in trips]),
        "waiting": mean([t.waiting for t in trips]),
        "stops": mean([t.stops for t in trips]),
        "speed": mean([t.route_length / t.travel for t in trips if t.travel > 0]),
    }


class SeedPair:
    """Aynı senaryo ve tohumun sabit ve adaptif koşusu."""

    def __init__(self, runs: dict[str, RunId], trips: dict[str, dict[str, Trip]]) -> None:
        self.runs = runs
        self.scenario, self.seed = runs[FIXED].scenario, runs[FIXED].seed
        fixed, adaptive = trips[FIXED].keys(), trips[ADAPTIVE].keys()
        common, only_adaptive = fixed & adaptive, adaptive - fixed
        self.common = len(common)
        self.only_fixed = len(fixed - adaptive)
        self.only_adaptive = len(only_adaptive)
        self.means = {mode: trip_means([trips[mode][v] for v in common]) for mode in MODES}
        self.only_adaptive_means = trip_means([trips[ADAPTIVE][v] for v in only_adaptive])

    def csv_row(self) -> dict[str, object]:
        row: dict[str, object] = {
            "scenario": self.scenario, "seed": self.seed,
            "fixed_run": self.runs[FIXED].text, "adaptive_run": self.runs[ADAPTIVE].text,
            "common": self.common, "only_fixed": self.only_fixed, "only_adaptive": self.only_adaptive,
        }
        for mode in MODES:
            row.update({f"{mode}_{key}": value for key, value in self.means[mode].items()})
        row.update({f"only_adaptive_{key}": value for key, value in self.only_adaptive_means.items()})
        return row


@dataclass(frozen=True)
class PairedTripRow(ModeComparison):
    """Ortak araçların karşılaştırması; CSV'de tohum ve ortalama araç sayısı da yazılır."""

    seeds: int
    common_mean: float

    def _identity(self) -> dict[str, object]:
        return {**super()._identity(), "seeds": self.seeds, "common_mean": self.common_mean}


class PairedTripComparison:
    """Senaryo × gösterge özeti: tohum başına ortalamaların ortalaması.

    tripinfo.xml'i olmayan tohum atlanır ve uyarıda adıyla yazılır.
    """

    def __init__(self, runs: list[RunId], trip_dir: Path, reader: TripinfoReader | None = None) -> None:
        self._base = trip_dir.resolve()
        self._reader = reader or TripinfoReader()
        self.warnings: list[str] = []
        self.pairs = [pair for runs_by_mode in self._matching(runs) if (pair := self._load(runs_by_mode))]
        self.scenarios = ordered_scenarios(p.scenario for p in self.pairs)
        self.rows = [self._compare(scenario, metric) for scenario in self.scenarios for metric in TRIP_METRICS]

    def group(self, scenario: str) -> list[SeedPair]:
        return [p for p in self.pairs if p.scenario == scenario]

    @staticmethod
    def _matching(runs: list[RunId]) -> list[dict[str, RunId]]:
        """İki modda da koşulmuş (senaryo, tohum) çiftleri, senaryo ve tohum sırasıyla."""
        by_key = {(r.scenario, r.seed, r.mode): r for r in runs}
        keys = sorted({(r.scenario, r.seed) for r in runs}, key=lambda key: (int(key[0][1:]), key[1]))
        return [{mode: by_key[(*key, mode)] for mode in MODES}
                for key in keys if all((*key, mode) in by_key for mode in MODES)]

    def _load(self, runs: dict[str, RunId]) -> SeedPair | None:
        paths = {mode: self._trip_path(run) for mode, run in runs.items()}
        missing = [str(p) for p in paths.values() if not p.is_file()]
        if missing:
            run = runs[FIXED]
            self.warnings.append(f"aynı araçlar: {run.scenario} tohum {run.seed} atlandı, "
                                 f"dosya yok: {', '.join(missing)}")
            return None
        return SeedPair(runs, {mode: self._reader.read(path) for mode, path in paths.items()})

    def _trip_path(self, run: RunId) -> Path:
        path = (self._base / run.text / "tripinfo.xml").resolve()
        if self._base not in path.parents:  # koşu kimliği klasör dışına çıkamaz
            raise ComparisonError(f"Geçersiz koşu klasörü: {path}")
        return path

    def _compare(self, scenario: str, metric: Metric) -> PairedTripRow:
        group = self.group(scenario)
        values = {mode: [v for p in group if not math.isnan(v := p.means[mode][metric.column])] for mode in MODES}
        return PairedTripRow(scenario, metric, values, len(group), mean([p.common for p in group]))
