"""Rapor bölümleri: her sınıf bir sonucu Markdown'a çevirir. Hesap yapmaz, dosya yazmaz."""
from __future__ import annotations

from typing import Protocol

from .formatting import md_table, md_warnings, tr_num, tr_pct
from .metrics import MODE_LABEL, MODES, ModeComparison
from .system import SystemMetrics, SystemQuery, number_or_none
from .traffic import RunComparison, TrafficComparison
from .trips import PairedTripComparison

COMPARISON_HEADERS = ["Gösterge", "Sabit", "Adaptif", "Değişim", "İyileşme"]


class Section(Protocol):
    """Raporun bir bölümü."""

    def render(self) -> str: ...


def mean_with_range(row: ModeComparison, mode: str) -> str:
    return f"{tr_num(row.mean(mode))} ({tr_num(row.low(mode))}–{tr_num(row.high(mode))})"


def comparison_cells(row: ModeComparison, mode_cells: list[str]) -> list[str]:
    return [f"{row.metric.label} ({row.metric.unit})", *mode_cells,
            tr_pct(row.change_pct), tr_pct(row.improvement_pct)]


class TrafficSection:
    """Senaryo başına sabit/adaptif tablosu."""

    _INTRO = (
        "Değerler senaryo × mod için tohumların ortalamasıdır (parantez içinde en küçük–en büyük). "
        "Değişim, adaptifin sabite göre yüzde farkıdır; iyileşme, sütunun iyi yönüne göre işaretlidir "
        "(bekleme, yolculuk, kuyruk ve duruşta azalış; geçen araç ve hızda artış iyidir)."
    )

    def __init__(self, comparison: TrafficComparison) -> None:
        self._comparison = comparison

    def render(self) -> str:
        out = ["## Trafik: sabit ve adaptif kontrol", "", self._INTRO]
        for scenario in self._comparison.scenarios:
            rows = [self._cells(r) for r in self._comparison.rows if r.scenario == scenario]
            out += ["", f"### {scenario}", "", md_table(COMPARISON_HEADERS, rows)]
        return "\n".join(out + md_warnings(self._comparison.warnings)) + "\n"

    @staticmethod
    def _cells(row: RunComparison) -> list[str]:
        return comparison_cells(row, [f"{mean_with_range(row, mode)}, n={row.count(mode)}" for mode in MODES])


class PairedTripsSection:
    """Aynı araçların karşılaştırması ve tohum başına araç sayıları."""

    _INTRO = (
        "Yukarıdaki ortalamalar yalnızca yolculuğunu bitiren araçlardandır. Burada aynı tohumun iki "
        "modunda da yolculuğunu bitiren araçlar kimlikle eşleştirilir; değerler tohum başına "
        "ortalamaların ortalamasıdır (parantez içinde en küçük–en büyük tohum)."
    )
    _SEED_HEADERS = ["Tohum", "Ortak araç", "Yalnız sabitte biten", "Yalnız adaptifte biten",
                     "Onların yolculuğu (sn)", "Onların hızı (m/sn)"]

    def __init__(self, comparison: PairedTripComparison) -> None:
        self._comparison = comparison

    def render(self) -> str:
        title = ["## Trafik: aynı araçlar", ""]
        if not self._comparison.pairs:
            return "\n".join(title + self._not_done()) + "\n"
        out = title + [self._INTRO]
        for scenario in self._comparison.scenarios:
            out += ["", f"### {scenario}", "", self._metric_table(scenario), "", self._seed_table(scenario)]
        return "\n".join(out + md_warnings(self._comparison.warnings)) + "\n"

    def _not_done(self) -> list[str]:
        out = ["Yapılmadı: tripinfo.xml dosyaları bulunamadı (--tripinfo)."]
        if self._comparison.warnings:
            out += [""] + [f"- {w}" for w in self._comparison.warnings]
        return out

    def _metric_table(self, scenario: str) -> str:
        return md_table(COMPARISON_HEADERS, [
            comparison_cells(r, [mean_with_range(r, mode) for mode in MODES])
            for r in self._comparison.rows if r.scenario == scenario])

    def _seed_table(self, scenario: str) -> str:
        return md_table(self._SEED_HEADERS, [
            [str(p.seed), str(p.common), str(p.only_fixed), str(p.only_adaptive),
             tr_num(p.only_adaptive_means["travel"], 1), tr_num(p.only_adaptive_means["speed"])]
            for p in self._comparison.group(scenario)])


class SystemSection:
    """Akış hızı, gecikme, süreklilik ve reddedilen mesajlar."""

    _SUMMARY_HEADERS = ["Mod", "Koşu", "Kayıt/sn", "Aktarım p50 / p95", "İşleme p50 / p95",
                        "Plan değişimi", "Uçtan uca p50 / p95"]
    # Başlık, sorgu, sütun
    _CONTINUITY = (
        ("Eksik seq", SystemQuery.RAW_CONTINUITY, "eksik_seq"),
        ("Tekrar seq", SystemQuery.RAW_CONTINUITY, "tekrar_seq"),
        ("Kaydı olmayan sim sn", SystemQuery.RAW_CONTINUITY, "eksik_sim_sn"),
        ("Gelmeyen pencere", SystemQuery.WINDOW_CONTINUITY, "eksik_pencere"),
        ("Tekrar gelen pencere", SystemQuery.WINDOW_CONTINUITY, "tekrar_gelen"),
        ("İç eksik pencere", SystemQuery.WINDOW_CONTINUITY, "ic_eksik_pencere"),
    )

    def __init__(self, metrics: SystemMetrics) -> None:
        self._metrics = metrics

    def render(self) -> str:
        out = ["## Sistem metrikleri", "", *self._summary(), *self._continuity()]
        rejected = self._metrics.total(SystemQuery.REJECTED, "secilen_kosulardan")
        return "\n".join(out + ["", f"**Reddedilen mesaj (seçilen koşular):** {rejected}"]) + "\n"

    def _summary(self) -> list[str]:
        rows = self._metrics.rows(SystemQuery.MODE_SUMMARY)
        if not rows:
            return []
        return ["Mod başına, seçilen bütün koşuların ölçümleri üzerinden (ms; p50 ortanca, p95 yüzde 95'lik dilim).",
                "", md_table(self._SUMMARY_HEADERS, [self._summary_cells(r) for r in rows])]

    @staticmethod
    def _summary_cells(row: dict[str, str]) -> list[str]:
        def latency(name: str) -> str:
            return " / ".join(tr_num(number_or_none(row[f"{name}_{p}"]), 0) for p in ("p50", "p95"))

        return [MODE_LABEL.get(row["mod"], row["mod"]), row["kosu"],
                tr_num(number_or_none(row["kayit_per_sn_ort"])),
                latency("aktarim"), latency("isleme_tam"), row["plan_degisimi"], latency("uctan_uca")]

    def _continuity(self) -> list[str]:
        if not any(self._metrics.rows(query) for _, query, _ in self._CONTINUITY):
            return []
        totals = [str(self._metrics.total(query, column)) for _, query, column in self._CONTINUITY]
        return ["", "**Süreklilik (seçilen koşuların toplamı):**", "",
                md_table([title for title, _, _ in self._CONTINUITY], [totals])]
