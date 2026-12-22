"""Grafikler: ortak çubuk grafiği görünümü ve ondan türeyen iki grafik."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter

from .formatting import tr_num, tr_pct
from .metrics import ADAPTIVE, FIXED, MODE_LABEL, MODES, Metric
from .system import SystemMetrics, SystemQuery, number_or_none
from .traffic import TrafficComparison


class ModeBarChart(ABC):
    """Grup başına sabit ve adaptif çubuğu olan grafik. Alt sınıf yalnızca içeriği çizer."""

    # Doğrulanmış kategorik paletin ilk iki rengi (mavi, turuncu); renk modu izler, sırayı değil.
    COLOR = {FIXED: "#257de0", ADAPTIVE: "#f47230"}
    TEXT = "#191919"
    TEXT_2 = "#666666"
    GRID = "#e5e5e5"
    WIDTH = 0.36
    GAP = 0.04  # çubuklar arasında boşluk

    def save(self, path: Path) -> None:
        figure = Figure(figsize=(7.2, 4.2), dpi=150)
        self._draw(figure, figure.subplots())
        figure.tight_layout()
        figure.savefig(path, facecolor="white")

    @abstractmethod
    def _draw(self, figure: Figure, ax: Axes) -> None: ...

    def _offset(self, mode: str) -> float:
        return (MODES.index(mode) - 0.5) * (self.WIDTH + self.GAP)

    def _label_value(self, ax: Axes, text: str, x: float, y: float, gap: int) -> None:
        ax.annotate(text, (x, y), xytext=(0, gap), textcoords="offset points",
                    ha="center", va="bottom", fontsize=8, color=self.TEXT)

    def _finish(self, ax: Axes, groups: list[str], unit: str, title: str) -> None:
        ax.set_xticks(range(len(groups)), groups)
        ax.set_ylabel(unit, color=self.TEXT_2, fontsize=9)
        ax.set_title(title, loc="left", fontsize=11, color=self.TEXT)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: tr_num(v, 0 if float(v).is_integer() else 1)))
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(self.TEXT_2)
        ax.tick_params(colors=self.TEXT_2, labelsize=9, length=0)
        ax.yaxis.grid(True, color=self.GRID, linewidth=0.8)
        ax.set_axisbelow(True)


class TrafficChart(ModeBarChart):
    """Tek gösterge: senaryo grupları içinde sabit/adaptif çubukları, tohumlar nokta."""

    def __init__(self, metric: Metric, comparison: TrafficComparison) -> None:
        self._metric = metric
        self._scenarios = comparison.scenarios
        self._rows = {r.scenario: r for r in comparison.rows if r.metric == metric}

    def _draw(self, figure: Figure, ax: Axes) -> None:
        top = max([0.0, *(value for row in self._rows.values() for mode in MODES for value in row.values[mode])])
        for mode in MODES:
            self._draw_mode(ax, mode)
        for k, scenario in enumerate(self._scenarios):
            ax.annotate(f"değişim {tr_pct(self._rows[scenario].change_pct)}", (k, top * 1.12),
                        ha="center", fontsize=8.5, color=self.TEXT_2)
        ax.set_ylim(0, top * 1.22 if top > 0 else 1)
        better = "düşük olan iyi" if self._metric.lower_is_better else "yüksek olan iyi"
        self._finish(ax, self._scenarios, self._metric.unit,
                     f"{self._metric.label} ({self._metric.unit}), {better}")
        ax.legend(frameon=False, fontsize=9, loc="upper left", bbox_to_anchor=(0, -0.08), ncol=2)
        figure.text(0.01, 0.01, "Çubuk: tohum ortalaması · nokta: tek tohum", fontsize=7.5, color=self.TEXT_2)

    def _draw_mode(self, ax: Axes, mode: str) -> None:
        xs = [k + self._offset(mode) for k in range(len(self._scenarios))]
        rows = [self._rows[s] for s in self._scenarios]
        ax.bar(xs, [r.mean(mode) for r in rows], width=self.WIDTH, color=self.COLOR[mode],
               label=MODE_LABEL[mode], zorder=2)
        for x, row in zip(xs, rows):
            seeds = row.values[mode]
            ax.scatter([x] * len(seeds), seeds, s=14, color="white", edgecolors=self.TEXT, linewidths=0.8, zorder=3)
            if seeds:
                # Etiket, çubuğun ve tohum noktalarının üstünde: noktalarla çakışmaz
                self._label_value(ax, tr_num(row.mean(mode), 1), x, row.high(mode), gap=5)


class LatencyChart(ModeBarChart):
    """Mod başına gecikmeler (sn): çubuk p50, çizgi ucu p95. Hepsi aynı birimde, tek eksen."""

    _GROUPS = {
        "aktarim": "Kafka → ClickHouse\naktarım",
        "isleme_tam": "İşleme\n(tam pencere)",
        "uctan_uca": "Uçtan uca\n(plan uygulanana dek)",
    }

    def __init__(self, metrics: SystemMetrics) -> None:
        self._by_mode = {r["mod"]: r for r in metrics.rows(SystemQuery.MODE_SUMMARY)}

    @property
    def has_data(self) -> bool:
        return bool(self._by_mode)

    def _draw(self, figure: Figure, ax: Axes) -> None:
        for mode in (m for m in MODES if m in self._by_mode):
            for k, name in enumerate(self._GROUPS):
                self._draw_latency(ax, mode, k, self._seconds(mode, f"{name}_p50"), self._seconds(mode, f"{name}_p95"))
        self._finish(ax, list(self._GROUPS.values()), "sn",
                     "Sistem gecikmesi (sn), mod başına: çubuk ortanca, çizgi ucu p95")
        ax.legend(frameon=False, fontsize=9, loc="upper left")

    def _seconds(self, mode: str, column: str) -> float | None:
        milliseconds = number_or_none(self._by_mode[mode][column])
        return None if milliseconds is None else milliseconds / 1000

    def _draw_latency(self, ax: Axes, mode: str, group: int, p50: float | None, p95: float | None) -> None:
        x = group + self._offset(mode)
        if p50 is None:
            ax.annotate("oluşmaz", (x, 0), xytext=(0, 3), textcoords="offset points", ha="center",
                        fontsize=8, color=self.TEXT_2, rotation=90, va="bottom")
            return
        ax.bar(x, p50, width=self.WIDTH, color=self.COLOR[mode],
               label=MODE_LABEL[mode] if group == 0 else None, zorder=2)
        if p95 is not None:
            ax.plot([x, x], [p50, p95], color=self.TEXT, linewidth=1.2, zorder=3)
            ax.plot([x - self.WIDTH / 4, x + self.WIDTH / 4], [p95, p95], color=self.TEXT, linewidth=1.2, zorder=3)
        self._label_value(ax, tr_num(p50, 1), x, max(p50, p95 or 0), gap=4)
