"""Karşılaştırma raporu: okuma, hesap, bölüm ve grafik sınıflarını sırayla çalıştırır."""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from .charts import LatencyChart, TrafficChart
from .clickhouse import ClickHouseClient, SqlFile
from .output import OutputFolder
from .sections import PairedTripsSection, Section, SystemSection, TrafficSection
from .system import SystemMetrics, SystemQuery
from .traffic import TRAFFIC_METRICS, TrafficComparison, TrafficCsvReader, TrafficRun
from .trips import PairedTripComparison


@dataclass(frozen=True)
class ReportOptions:
    """Komut satırından gelen seçimler."""

    traffic_csv: Path
    runs_re: re.Pattern[str]
    tripinfo_dir: Path | None  # None: aynı araçlar karşılaştırması yapılmaz
    sql_file: Path | None  # None: ClickHouse'a bağlanılmaz


class ComparisonReport:
    def __init__(self, options: ReportOptions, output: OutputFolder) -> None:
        self._options = options
        self._output = output
        self._markdown: list[str] = []
        self.warnings: list[str] = []
        self.run_count = 0

    def build(self) -> None:
        runs = TrafficCsvReader(self._options.traffic_csv, self._options.runs_re).read()
        self.run_count = len(runs)
        self._markdown = ["# Sonuçlar", "", f"Kaynak: `{self._options.traffic_csv.name}` ({len(runs)} koşu), "
                          f"koşu deseni `{self._options.runs_re.pattern}`.", ""]
        self._add_traffic(runs)
        if self._options.tripinfo_dir is not None:
            self._add_paired_trips(runs, self._options.tripinfo_dir)
        if self._options.sql_file is not None:
            self._add_system(runs, self._options.sql_file)
        self._output.write_text("sonuclar.md", "\n".join(self._markdown))

    def _add_section(self, section: Section) -> None:
        self._markdown.append(section.render())

    def _add_traffic(self, runs: list[TrafficRun]) -> None:
        comparison = TrafficComparison(runs)
        self._output.write_csv("trafik_karsilastirma.csv", [r.csv_row() for r in comparison.rows])
        for metric in TRAFFIC_METRICS:
            self._output.write_chart(f"trafik_{metric.file}.png", TrafficChart(metric, comparison))
        self._add_section(TrafficSection(comparison))
        self.warnings += comparison.warnings

    def _add_paired_trips(self, runs: list[TrafficRun], trip_dir: Path) -> None:
        comparison = PairedTripComparison([r.run for r in runs], trip_dir)
        self._add_section(PairedTripsSection(comparison))
        self.warnings += comparison.warnings
        if not comparison.pairs:
            self.warnings.append("aynı araçlar karşılaştırması yapılmadı: tripinfo.xml bulunamadı")
            return
        self._output.write_csv("trafik_ayni_araclar.csv", [r.csv_row() for r in comparison.rows])
        self._output.write_csv("trafik_ayni_araclar_tohum.csv", [p.csv_row() for p in comparison.pairs])

    def _add_system(self, runs: list[TrafficRun], sql_file: Path) -> None:
        metrics = SystemMetrics.load(ClickHouseClient.from_env(), SqlFile(sql_file), self._options.runs_re.pattern)
        for query in SystemQuery:
            if rows := metrics.rows(query):
                self._output.write_csv(f"{query.file}.csv", rows)
        chart = LatencyChart(metrics)
        if chart.has_data:
            self._output.write_chart("sistem_gecikme.png", chart)
        if mismatches := metrics.mismatches({r.run.text for r in runs}):
            self._markdown += ["", "**Koşu eşleşmesi:** trafik ve sistem metrikleri aynı koşulardan gelmiyor.", ""]
            self._markdown += [f"- {w}" for w in mismatches]
            self.warnings += mismatches
        self._markdown.append("")
        self._add_section(SystemSection(metrics))
