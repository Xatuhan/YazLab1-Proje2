"""Sabit ve adaptif kontrolü karşılaştıran tabloları ve grafikleri üretir (komut satırı).

Girdiler:
  * Trafik metrikleri: koşu başına CSV (simulation/traffic_metrics.py çıktısı, varsayılan
    analysis/data/traffic_metrics.csv). Senaryo × mod için tohumların ortalaması alınır, adaptifin
    sabite göre yüzde değişimi hesaplanır.
  * Sistem metrikleri: ClickHouse'tan, analysis/system_metrics.sql'deki sorgularla (salt okunur
    kullanıcıyla, HTTP üzerinden).
  * Aynı araçlar karşılaştırması: koşuların SUMO tripinfo.xml dosyaları (--tripinfo klasörü,
    <klasör>/<run_id>/tripinfo.xml). Trafik CSV'sindeki ortalamalar yalnızca yolculuğunu bitiren
    araçlardandır; adaptif mod daha çok aracı bitirince ortalama yanıltabilir. Bu yüzden aynı tohumun
    iki modunda da yolculuğunu bitiren araçlar kimlikle eşleştirilip ayrıca karşılaştırılır.

Çıktılar (--cikti klasörüne): tablolar CSV ve Markdown, grafikler PNG.

İşi comparison/ paketindeki sınıflar yapar. Bağımlılık yalnızca matplotlib; geri kalanı Python'un
standart kütüphanesi. Çalıştırma: README > Sonuç analizi.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# İmaj `python -I` ile çalışır: betiğin klasörü kendiliğinden arama yoluna girmez, açıkça eklenir.
sys.path.insert(0, str(ROOT / "analysis"))

from comparison.errors import ComparisonError  # noqa: E402
from comparison.output import OutputFolder  # noqa: E402
from comparison.report import ComparisonReport, ReportOptions  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--trafik", type=Path, default=ROOT / "analysis" / "data" / "traffic_metrics.csv",
                        help="koşu başına trafik CSV'si")
    parser.add_argument("--cikti", type=Path, default=ROOT / "results" / "analiz", help="çıktı klasörü")
    parser.add_argument("--kosular", default=r"^s[0-9]+_(fixed|adaptive)_[0-9]+",
                        help="hangi koşular (düzenli ifade; trafik CSV'sine ve ClickHouse'a aynı uygulanır)")
    parser.add_argument("--sistem-yok", action="store_true", help="ClickHouse'a bağlanma, yalnız trafik tabloları")
    parser.add_argument("--tripinfo", type=Path, default=ROOT / "results",
                        help="koşu klasörlerinin bulunduğu yer (<klasör>/<run_id>/tripinfo.xml), aynı araçlar için")
    parser.add_argument("--ayni-arac-yok", action="store_true", help="aynı araçlar karşılaştırmasını yapma")
    return parser.parse_args()


def read_options(args: argparse.Namespace) -> ReportOptions:
    try:
        runs_re = re.compile(args.kosular)
    except re.error as exc:
        raise ComparisonError(f"--kosular geçerli bir düzenli ifade değil: {exc}") from None
    return ReportOptions(
        traffic_csv=args.trafik,
        runs_re=runs_re,
        tripinfo_dir=None if args.ayni_arac_yok else args.tripinfo,
        sql_file=None if args.sistem_yok else ROOT / "analysis" / "system_metrics.sql",
    )


def main() -> int:
    args = parse_args()
    try:
        output = OutputFolder(args.cikti)
        report = ComparisonReport(read_options(args), output)
        report.build()
    except ComparisonError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"{report.run_count} koşu okundu; çıktılar: {output.path}")
    for name in output.written:
        print(f"  {name}")
    for warning in report.warnings:
        print(f"Uyarı: {warning}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
