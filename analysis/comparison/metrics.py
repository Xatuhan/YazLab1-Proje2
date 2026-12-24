"""Göstergeler, koşu kimliği ve iki kontrol modunun karşılaştırması. Dosya ya da ağ erişimi yok."""
from __future__ import annotations

import math
import re
import statistics
from dataclasses import dataclass
from typing import ClassVar, Iterable

FIXED = "fixed"
ADAPTIVE = "adaptive"
MODES = (FIXED, ADAPTIVE)
MODE_LABEL = {FIXED: "Sabit", ADAPTIVE: "Adaptif"}


@dataclass(frozen=True)
class Metric:
    """Karşılaştırılan tek bir gösterge."""

    column: str
    label: str  # tablo ve grafik başlığı
    unit: str
    lower_is_better: bool
    file: str = ""  # PNG dosya adı; grafiği çizilmeyen göstergede boş

    def improvement(self, change_pct: float) -> float:
        """Düşük olan iyiyse azalış, yüksek olan iyiyse artış iyileşmedir."""
        return -change_pct if self.lower_is_better else change_pct


@dataclass(frozen=True)
class RunId:
    """Koşu kimliği: <senaryo>_<mod>_<tohum>[_etiket] (docs/sozlesme.md)."""

    text: str
    scenario: str
    mode: str
    seed: int

    _PATTERN: ClassVar[re.Pattern[str]] = re.compile(
        r"^(s[0-9]+)_(fixed|adaptive)_([0-9]+)(?:_[A-Za-z0-9_.:-]+)?$")

    @classmethod
    def parse(cls, text: str) -> RunId:
        match = cls._PATTERN.fullmatch(text)
        if not match:
            raise ValueError(f"koşu kimliği beklenen biçimde değil: {text!r}")
        return cls(text, match.group(1).upper(), match.group(2), int(match.group(3)))


def ordered_scenarios(names: Iterable[str]) -> list[str]:
    """S1, S2, … S10: metin değil sayı sırası."""
    return sorted(set(names), key=lambda name: int(name[1:]))


def mean(values: list[float]) -> float:
    return statistics.fmean(values) if values else math.nan


@dataclass(frozen=True)
class ModeComparison:
    """Bir senaryo ve göstergede iki modun değerleri (tohum başına bir değer)."""

    scenario: str
    metric: Metric
    values: dict[str, list[float]]

    def mean(self, mode: str) -> float:
        return mean(self.values[mode])

    def low(self, mode: str) -> float:
        return min(self.values[mode], default=math.nan)

    def high(self, mode: str) -> float:
        return max(self.values[mode], default=math.nan)

    @property
    def change_pct(self) -> float:
        """Adaptifin sabite göre yüzde farkı; sabit yoksa ya da 0 ise tanımsız (nan)."""
        base = self.mean(FIXED)
        if not base or math.isnan(base):
            return math.nan
        return (self.mean(ADAPTIVE) - base) / base * 100

    @property
    def improvement_pct(self) -> float:
        return self.metric.improvement(self.change_pct)

    def csv_row(self) -> dict[str, object]:
        row = self._identity()
        for mode in MODES:
            row.update(self._mode_columns(mode))
        row.update(change_pct=self.change_pct, improvement_pct=self.improvement_pct)
        return row

    def _identity(self) -> dict[str, object]:
        return {"scenario": self.scenario, "metric": self.metric.column,
                "label": self.metric.label, "unit": self.metric.unit}

    def _mode_columns(self, mode: str) -> dict[str, object]:
        return {f"{mode}_mean": self.mean(mode), f"{mode}_min": self.low(mode), f"{mode}_max": self.high(mode)}
