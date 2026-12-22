"""Sistem metrikleri: analysis/system_metrics.sql sorgularını çalıştırır, sonuçları adıyla tutar."""
from __future__ import annotations

from enum import Enum

from .clickhouse import ClickHouseClient, SqlFile

Rows = list[dict[str, str]]


class SystemQuery(Enum):
    """system_metrics.sql'deki sorgu numarası ve çıktı dosyasının adı."""

    FLOW = (1, "sistem_akis_hizi")
    RAW_CONTINUITY = (2, "sistem_sureklilik_ham")
    WINDOW_CONTINUITY = (3, "sistem_sureklilik_pencere")
    RUN_LATENCY = (4, "sistem_gecikme_kosu")
    MODE_SUMMARY = (5, "sistem_mod_ozeti")
    REJECTED = (6, "sistem_reddedilen")

    def __init__(self, number: int, file: str) -> None:
        self.number = number
        self.file = file


def number_or_none(value: str | None) -> float | None:
    """ClickHouse CSV'sindeki boş ya da NULL (\\N) değer None olur."""
    return None if value in (None, "", "\\N") else float(value)


class SystemMetrics:
    """Seçilen koşuların sistem ölçümleri."""

    def __init__(self, results: dict[SystemQuery, Rows]) -> None:
        self._results = results

    @classmethod
    def load(cls, client: ClickHouseClient, sql_file: SqlFile, runs_pattern: str) -> SystemMetrics:
        queries = sql_file.queries()
        return cls({q: client.query(queries[q.number], {"runs": runs_pattern})
                    for q in SystemQuery if q.number in queries})

    def rows(self, query: SystemQuery) -> Rows:
        return self._results.get(query, [])

    def total(self, query: SystemQuery, column: str) -> int:
        return sum(int(number_or_none(row[column]) or 0) for row in self.rows(query))

    def run_ids(self) -> set[str]:
        return {row["run_id"] for row in self.rows(SystemQuery.FLOW)}

    def mismatches(self, traffic_runs: set[str]) -> list[str]:
        """Trafik CSV'si ile ClickHouse aynı koşuları içermiyorsa farkı anlatan uyarılar."""
        warnings = []
        if only_traffic := sorted(traffic_runs - self.run_ids()):
            warnings.append(f"ClickHouse'ta olmayan koşular ({len(only_traffic)}): {', '.join(only_traffic)}")
        if only_system := sorted(self.run_ids() - traffic_runs):
            warnings.append(f"Trafik CSV'sinde olmayan koşular ({len(only_system)}): {', '.join(only_system)}")
        return warnings
