"""Sabit ve adaptif kontrolü karşılaştıran tabloları ve grafikleri üretir.

Girdiler:
  * Trafik metrikleri: A'nın koşu başına CSV'si (simulation/traffic_metrics.py çıktısı,
    varsayılan analysis/data/traffic_metrics.csv). Senaryo × mod için tohumların ortalaması alınır,
    adaptifin sabite göre yüzde değişimi hesaplanır.
  * Sistem metrikleri: ClickHouse'tan, analysis/system_metrics.sql'deki sorgularla (salt okunur
    kullanıcıyla, HTTP üzerinden).
  * Aynı araçlar karşılaştırması: koşuların SUMO tripinfo.xml dosyaları (--tripinfo klasörü,
    <klasör>/<run_id>/tripinfo.xml). Trafik CSV'sindeki ortalamalar yalnızca yolculuğunu bitiren
    araçlardandır; adaptif mod daha çok aracı bitirince ortalama yanıltabilir. Bu yüzden aynı tohumun
    iki modunda da yolculuğunu bitiren araçlar kimlikle eşleştirilip ayrıca karşılaştırılır.

Çıktılar (--cikti klasörüne): tablolar CSV ve Markdown, grafikler PNG.

Çalıştırma: README > Deneyler > Sonuç analizi. Bağımlılık yalnızca matplotlib; geri kalanı Python'un
standart kütüphanesi.
"""
from __future__ import annotations

import argparse
import base64
import csv
import io
import math
import os
import re
import statistics
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL_FILE = ROOT / "analysis" / "system_metrics.sql"

MODES = ("fixed", "adaptive")
MODE_LABEL = {"fixed": "Sabit", "adaptive": "Adaptif"}
# Doğrulanmış kategorik paletin ilk iki rengi (mavi, turuncu); renk modu izler, sırayı değil.
MODE_COLOR = {"fixed": "#257de0", "adaptive": "#f47230"}
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"

RUN_ID_RE = re.compile(r"^(s[0-9]+)_(fixed|adaptive)_([0-9]+)(?:_[A-Za-z0-9_.:-]+)?$")


@dataclass(frozen=True)
class Metric:
    column: str
    label: str  # tablo ve grafik başlığı
    unit: str
    lower_is_better: bool
    file: str  # PNG dosya adı


# A'nın CSV'sindeki karşılaştırılan sütunlar. "İyileşme" yönü sütuna göre değişir.
METRICS = (
    Metric("avg_waiting_time_s", "Ortalama bekleme süresi", "sn", True, "bekleme_suresi"),
    Metric("avg_travel_time_s", "Ortalama yolculuk süresi", "sn", True, "yolculuk_suresi"),
    Metric("avg_queue_vehicles", "Ortalama kuyruk", "araç", True, "kuyruk"),
    Metric("avg_stops", "Araç başına ortalama duruş", "adet", True, "durus"),
    Metric("throughput_veh_per_h", "Geçen araç", "araç/sa", False, "gecen_arac"),
    Metric("avg_speed_mps", "Ortalama hız", "m/sn", False, "hiz"),
)
REQUIRED_COLUMNS = ("run_id", "scenario", "mode", "seed", "teleports") + tuple(m.column for m in METRICS)

# system_metrics.sql'deki sorgu numarası → çıktı dosyası adı
SYSTEM_QUERIES = {
    1: "sistem_akis_hizi",
    2: "sistem_sureklilik_ham",
    3: "sistem_sureklilik_pencere",
    4: "sistem_gecikme_kosu",
    5: "sistem_mod_ozeti",
    6: "sistem_reddedilen",
}


# --- Biçimlendirme ------------------------------------------------------------------------------


def tr_num(value: float | None, digits: int = 2) -> str:
    """Türkçe ondalık virgülle sayı (Markdown ve grafik için; CSV'de nokta kalır)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "yok"
    text = f"{value:,.{digits}f}"  # 1,234.5 → Türkçe yazımla 1.234,5
    return text.replace(",", "\0").replace(".", ",").replace("\0", ".")


def tr_pct(value: float | None) -> str:
    if value is None or math.isnan(value):
        return "yok"
    sign = "+" if value > 0 else ("\u2212" if value < 0 else "")
    return f"{sign}%{tr_num(abs(value), 1)}"  # Türkçede yüzde işareti sayının önünde


# --- Trafik metrikleri --------------------------------------------------------------------------


def load_traffic(path: Path, runs_re: re.Pattern[str]) -> list[dict]:
    """A'nın CSV'sini okur ve doğrular. Bozuk satır sessizce atlanmaz: hata verir."""
    if not path.is_file():
        raise SystemExit(f"Trafik CSV'si bulunamadı: {path}")
    rows: list[dict] = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise SystemExit(f"{path}: eksik sütun: {', '.join(missing)}")
        for line_no, raw in enumerate(reader, start=2):
            run_id = (raw["run_id"] or "").strip()
            if not runs_re.search(run_id):
                continue
            match = RUN_ID_RE.fullmatch(run_id)
            if not match:
                raise SystemExit(f"{path}:{line_no}: koşu kimliği beklenen biçimde değil: {run_id!r}")
            scenario, mode, seed = match.group(1).upper(), match.group(2), int(match.group(3))
            if raw["mode"].strip().lower() != mode or raw["scenario"].strip().upper() != scenario:
                raise SystemExit(f"{path}:{line_no}: senaryo/mod sütunları koşu kimliğiyle uyuşmuyor ({run_id})")
            row = {"run_id": run_id, "scenario": scenario, "mode": mode, "seed": seed}
            for column in ("teleports",) + tuple(m.column for m in METRICS):
                try:
                    value = float(raw[column])
                except (TypeError, ValueError):
                    raise SystemExit(f"{path}:{line_no}: {column} sayı değil: {raw[column]!r}") from None
                if not math.isfinite(value) or value < 0:
                    raise SystemExit(f"{path}:{line_no}: {column} geçersiz: {value}")
                row[column] = value
            rows.append(row)
    if not rows:
        raise SystemExit(f"{path}: seçilen koşu deseniyle eşleşen satır yok")
    seen: dict[tuple, str] = {}
    for row in rows:
        key = (row["scenario"], row["mode"], row["seed"])
        if key in seen and seen[key] == row["run_id"]:
            raise SystemExit(f"{path}: {row['run_id']} satırı iki kez var; CSV'yi düzeltin")
        if key in seen:
            raise SystemExit(
                f"Aynı senaryo/mod/tohum iki kez var: {seen[key]} ve {row['run_id']}. "
                "--kosular ile birini seçin."
            )
        seen[key] = row["run_id"]
    return rows


def summarize(rows: list[dict]) -> tuple[list[dict], list[str]]:
    """Senaryo × mod için tohum ortalaması ve adaptifin sabite göre yüzde değişimi."""
    warnings: list[str] = []
    scenarios = sorted({r["scenario"] for r in rows}, key=lambda s: int(s[1:]))
    table: list[dict] = []
    for scenario in scenarios:
        groups = {mode: [r for r in rows if r["scenario"] == scenario and r["mode"] == mode] for mode in MODES}
        for mode in MODES:
            if not groups[mode]:
                warnings.append(f"{scenario}: {MODE_LABEL[mode].lower()} koşu yok")
        seeds = {mode: sorted(r["seed"] for r in groups[mode]) for mode in MODES}
        if seeds["fixed"] != seeds["adaptive"]:
            warnings.append(f"{scenario}: iki modun tohumları farklı (sabit {seeds['fixed']}, adaptif {seeds['adaptive']})")
        for metric in METRICS:
            entry = {"scenario": scenario, "metric": metric.column, "label": metric.label, "unit": metric.unit}
            means = {}
            for mode in MODES:
                values = [r[metric.column] for r in groups[mode]]
                entry[f"{mode}_n"] = len(values)
                entry[f"{mode}_mean"] = statistics.fmean(values) if values else math.nan
                entry[f"{mode}_min"] = min(values) if values else math.nan
                entry[f"{mode}_max"] = max(values) if values else math.nan
                means[mode] = entry[f"{mode}_mean"]
            base = means["fixed"]
            change = (means["adaptive"] - base) / base * 100 if base and not math.isnan(base) else math.nan
            entry["change_pct"] = change
            # İyileşme: daha düşük daha iyiyse azalış, daha yüksek daha iyiyse artış.
            entry["improvement_pct"] = -change if metric.lower_is_better else change
            table.append(entry)
        teleports = {mode: sum(r["teleports"] for r in groups[mode]) for mode in MODES}
        if any(teleports.values()):
            warnings.append(
                f"{scenario}: SUMO teleport var (sabit {teleports['fixed']:.0f}, adaptif {teleports['adaptive']:.0f})"
            )
    return table, warnings


# --- Aynı araçlar (SUMO tripinfo.xml) -----------------------------------------------------------

# Tanımlar simulation/traffic_metrics.py ile aynı: yolculuk = duration, bekleme = waitingTime,
# duruş = waitingCount, hız = routeLength / duration (yalnız duration > 0).
TRIP_METRICS = (
    Metric("travel", "Ortalama yolculuk süresi", "sn", True, ""),
    Metric("waiting", "Ortalama bekleme süresi", "sn", True, ""),
    Metric("stops", "Araç başına ortalama duruş", "adet", True, ""),
    Metric("speed", "Ortalama hız", "m/sn", False, ""),
)
MAX_TRIPINFO_BYTES = 200 * 1024 * 1024  # 1800 sn'lik koşuda ~0,2 MB; sınır bozuk/yanlış dosyaya karşı


def load_tripinfo(path: Path) -> dict[str, tuple[float, float, float, float]]:
    """tripinfo.xml → {araç kimliği: (duration, waitingTime, waitingCount, routeLength)}.

    Bozuk değer sessizce atlanmaz: dosya adı ve araç kimliğiyle durur. Python'un XML ayrıştırıcısı
    dış varlıkları çözmez; dosya yerel SUMO çıktısıdır, yine de boyutu sınırlanır.
    """
    if path.stat().st_size > MAX_TRIPINFO_BYTES:
        raise SystemExit(f"{path}: dosya beklenenden büyük ({path.stat().st_size} bayt)")
    trips: dict[str, tuple[float, float, float, float]] = {}
    try:
        for _, elem in ET.iterparse(path, events=("end",)):
            if elem.tag != "tripinfo":
                continue
            vid = elem.get("id") or ""
            try:
                values = tuple(float(elem.get(k, "")) for k in ("duration", "waitingTime", "waitingCount", "routeLength"))
            except ValueError:
                raise SystemExit(f"{path}: {vid!r} aracında sayı olmayan değer") from None
            if not vid or not all(math.isfinite(v) and v >= 0 for v in values):
                raise SystemExit(f"{path}: {vid!r} aracında geçersiz değer: {values}")
            if vid in trips:
                raise SystemExit(f"{path}: {vid!r} aracı iki kez var")
            trips[vid] = values  # type: ignore[assignment]
            elem.clear()
    except ET.ParseError as exc:
        raise SystemExit(f"{path}: XML okunamadı: {exc}") from None
    if not trips:
        raise SystemExit(f"{path}: hiç <tripinfo> yok")
    return trips


def _trip_means(trips: dict, ids: set[str]) -> dict[str, float]:
    if not ids:
        return {m.column: math.nan for m in TRIP_METRICS}
    speeds = [trips[i][3] / trips[i][0] for i in ids if trips[i][0] > 0]
    return {
        "travel": statistics.fmean(trips[i][0] for i in ids),
        "waiting": statistics.fmean(trips[i][1] for i in ids),
        "stops": statistics.fmean(trips[i][2] for i in ids),
        "speed": statistics.fmean(speeds) if speeds else math.nan,
    }


def paired_trips(rows: list[dict], trip_dir: Path) -> tuple[list[dict], list[dict], list[str]]:
    """Aynı senaryo ve tohumun sabit/adaptif koşularında yolculuğunu bitiren ortak araçlar.

    Döner: tohum başına ayrıntı, senaryo × gösterge özeti (tohum ortalamalarının ortalaması), uyarılar.
    tripinfo.xml'i olmayan tohum atlanır ve uyarıda adıyla yazılır.
    """
    warnings: list[str] = []
    base = trip_dir.resolve()
    by_key = {(r["scenario"], r["mode"], r["seed"]): r["run_id"] for r in rows}
    per_seed: list[dict] = []
    for scenario in sorted({r["scenario"] for r in rows}, key=lambda s: int(s[1:])):
        seeds = sorted({s for (sc, m, s) in by_key if sc == scenario and m == "fixed"}
                       & {s for (sc, m, s) in by_key if sc == scenario and m == "adaptive"})
        for seed in seeds:
            paths = {}
            for mode in MODES:
                path = (base / by_key[(scenario, mode, seed)] / "tripinfo.xml").resolve()
                if base not in path.parents:  # koşu kimliği klasör dışına çıkamaz
                    raise SystemExit(f"Geçersiz koşu klasörü: {path}")
                paths[mode] = path
            missing = [str(p) for p in paths.values() if not p.is_file()]
            if missing:
                warnings.append(f"aynı araçlar: {scenario} tohum {seed} atlandı, dosya yok: {', '.join(missing)}")
                continue
            trips = {mode: load_tripinfo(paths[mode]) for mode in MODES}
            common = trips["fixed"].keys() & trips["adaptive"].keys()
            only_adaptive = trips["adaptive"].keys() - trips["fixed"].keys()
            entry = {
                "scenario": scenario, "seed": seed,
                "fixed_run": by_key[(scenario, "fixed", seed)], "adaptive_run": by_key[(scenario, "adaptive", seed)],
                "common": len(common),
                "only_fixed": len(trips["fixed"].keys() - trips["adaptive"].keys()),
                "only_adaptive": len(only_adaptive),
            }
            for mode in MODES:
                for key, value in _trip_means(trips[mode], common).items():
                    entry[f"{mode}_{key}"] = value
            for key, value in _trip_means(trips["adaptive"], only_adaptive).items():
                entry[f"only_adaptive_{key}"] = value
            per_seed.append(entry)

    summary: list[dict] = []
    for scenario in sorted({e["scenario"] for e in per_seed}, key=lambda s: int(s[1:])):
        group = [e for e in per_seed if e["scenario"] == scenario]
        for metric in TRIP_METRICS:
            entry = {"scenario": scenario, "metric": metric.column, "label": metric.label, "unit": metric.unit,
                     "seeds": len(group), "common_mean": statistics.fmean(e["common"] for e in group)}
            for mode in MODES:
                values = [e[f"{mode}_{metric.column}"] for e in group if not math.isnan(e[f"{mode}_{metric.column}"])]
                entry[f"{mode}_mean"] = statistics.fmean(values) if values else math.nan
                entry[f"{mode}_min"] = min(values) if values else math.nan
                entry[f"{mode}_max"] = max(values) if values else math.nan
            fixed = entry["fixed_mean"]
            change = (entry["adaptive_mean"] - fixed) / fixed * 100 if fixed and not math.isnan(fixed) else math.nan
            entry["change_pct"] = change
            entry["improvement_pct"] = -change if metric.lower_is_better else change
            summary.append(entry)
    return per_seed, summary, warnings


def paired_markdown(per_seed: list[dict], summary: list[dict], warnings: list[str]) -> str:
    out = ["## Trafik: aynı araçlar", ""]
    if not per_seed:
        out.append("Yapılmadı: tripinfo.xml dosyaları bulunamadı (--tripinfo).")
        if warnings:
            out += [""] + [f"- {w}" for w in warnings]
        return "\n".join(out) + "\n"
    out.append(
        "Yukarıdaki ortalamalar yalnızca yolculuğunu bitiren araçlardandır. Burada aynı tohumun iki "
        "modunda da yolculuğunu bitiren araçlar kimlikle eşleştirilir; değerler tohum başına "
        "ortalamaların ortalamasıdır (parantez içinde en küçük–en büyük tohum)."
    )
    for scenario in sorted({e["scenario"] for e in per_seed}, key=lambda s: int(s[1:])):
        group = [e for e in per_seed if e["scenario"] == scenario]
        out += ["", f"### {scenario}", ""]
        rows = []
        for e in (x for x in summary if x["scenario"] == scenario):
            cells = [f"{e['label']} ({e['unit']})"]
            for mode in MODES:
                cells.append(f"{tr_num(e[mode + '_mean'])} ({tr_num(e[mode + '_min'])}–{tr_num(e[mode + '_max'])})")
            cells += [tr_pct(e["change_pct"]), tr_pct(e["improvement_pct"])]
            rows.append(cells)
        out.append(md_table(["Gösterge", "Sabit", "Adaptif", "Değişim", "İyileşme"], rows))
        out += ["", md_table(
            ["Tohum", "Ortak araç", "Yalnız sabitte biten", "Yalnız adaptifte biten",
             "Onların yolculuğu (sn)", "Onların hızı (m/sn)"],
            [[str(e["seed"]), str(e["common"]), str(e["only_fixed"]), str(e["only_adaptive"]),
              tr_num(e["only_adaptive_travel"], 1), tr_num(e["only_adaptive_speed"])] for e in group],
        )]
    if warnings:
        out += ["", "**Uyarılar:**", ""] + [f"- {w}" for w in warnings]
    return "\n".join(out) + "\n"


# --- Sistem metrikleri (ClickHouse) -------------------------------------------------------------


def split_sql(path: Path) -> dict[int, str]:
    """system_metrics.sql'i "-- [n]" satırlarından böler; her parça tek sorgudur."""
    parts: dict[int, list[str]] = {}
    current: int | None = None
    for line in path.read_text(encoding="utf-8").splitlines():
        header = re.match(r"^-- \[(\d+)\]", line)
        if header:
            current = int(header.group(1))
            parts[current] = []
        if current is not None:
            parts[current].append(line)
    queries = {}
    for number, lines in parts.items():
        text = "\n".join(lines).strip()
        if text.endswith(";"):
            text = text[:-1]
        code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("--"))
        if ";" in code:
            raise SystemExit(f"{path}: [{number}] bölümünde birden fazla sorgu var")
        queries[number] = text
    return queries


def clickhouse_query(sql: str, params: dict[str, str]) -> list[dict]:
    """Sorguyu ClickHouse HTTP arayüzüne gönderir. Değerler parametre olarak gider, SQL'e yazılmaz."""
    url = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
    if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
        raise SystemExit("CLICKHOUSE_URL http ya da https olmalı")
    user = os.environ.get("CLICKHOUSE_RO_USER", "grafana_ro")
    password = os.environ.get("CLICKHOUSE_RO_PASSWORD")
    if not password:
        raise SystemExit("CLICKHOUSE_RO_PASSWORD tanımlı değil (.env: CLICKHOUSE_GRAFANA_PASSWORD)")
    query = {
        "database": os.environ.get("CLICKHOUSE_DB", "traffic"),
        "default_format": "CSVWithNames",
        **{f"param_{k}": v for k, v in params.items()},
    }
    request = urllib.request.Request(
        f"{url.rstrip('/')}/?{urllib.parse.urlencode(query)}",
        data=sql.encode("utf-8"),
        method="POST",
        # Kimlik başlıkta gider; adrese (ve böylece günlüklere) yazılmaz.
        headers={
            "Authorization": "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode(),
            "Content-Type": "text/plain; charset=utf-8",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            body = response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace").strip().splitlines()[0][:300]
        raise SystemExit(f"ClickHouse sorgusu başarısız ({exc.code}): {detail}") from None
    except urllib.error.URLError as exc:
        raise SystemExit(
            f"ClickHouse'a bağlanılamadı ({url}): {exc.reason}. ClickHouse açık mı? "
            "Yalnız trafik tabloları için --sistem-yok."
        ) from None
    return list(csv.DictReader(io.StringIO(body)))


# --- Çıktılar -----------------------------------------------------------------------------------


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None) -> None:
    fields = fields or (list(rows[0].keys()) if rows else [])
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if isinstance(v, float) and math.isnan(v) else v) for k, v in row.items()})


def md_table(headers: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def traffic_markdown(table: list[dict], warnings: list[str]) -> str:
    out = ["## Trafik: sabit ve adaptif kontrol", ""]
    out.append(
        "Değerler senaryo × mod için tohumların ortalamasıdır (parantez içinde en küçük–en büyük). "
        "Değişim, adaptifin sabite göre yüzde farkıdır; iyileşme, sütunun iyi yönüne göre işaretlidir "
        "(bekleme, yolculuk, kuyruk ve duruşta azalış; geçen araç ve hızda artış iyidir)."
    )
    for scenario in sorted({e["scenario"] for e in table}, key=lambda s: int(s[1:])):
        out += ["", f"### {scenario}", ""]
        rows = []
        for e in (x for x in table if x["scenario"] == scenario):
            cells = [f"{e['label']} ({e['unit']})"]
            for mode in MODES:
                cells.append(
                    f"{tr_num(e[mode + '_mean'])} ({tr_num(e[mode + '_min'])}–{tr_num(e[mode + '_max'])}), n={e[mode + '_n']}"
                )
            cells += [tr_pct(e["change_pct"]), tr_pct(e["improvement_pct"])]
            rows.append(cells)
        out.append(md_table(["Gösterge", "Sabit", "Adaptif", "Değişim", "İyileşme"], rows))
    if warnings:
        out += ["", "**Uyarılar:**", ""] + [f"- {w}" for w in warnings]
    return "\n".join(out) + "\n"


def system_markdown(results: dict[int, list[dict]]) -> str:
    out = ["## Sistem metrikleri", ""]
    summary = results.get(5, [])
    if summary:
        out.append("Mod başına, seçilen bütün koşuların ölçümleri üzerinden (ms; p50 ortanca, p95 yüzde 95'lik dilim).")
        out.append("")
        rows = []
        for r in summary:
            rows.append([
                MODE_LABEL.get(r["mod"], r["mod"]),
                r["kosu"],
                tr_num(_f(r["kayit_per_sn_ort"])),
                f"{tr_num(_f(r['aktarim_p50']), 0)} / {tr_num(_f(r['aktarim_p95']), 0)}",
                f"{tr_num(_f(r['isleme_tam_p50']), 0)} / {tr_num(_f(r['isleme_tam_p95']), 0)}",
                r["plan_degisimi"],
                f"{tr_num(_f(r['uctan_uca_p50']), 0)} / {tr_num(_f(r['uctan_uca_p95']), 0)}",
            ])
        out.append(md_table(
            ["Mod", "Koşu", "Kayıt/sn", "Aktarım p50 / p95", "İşleme p50 / p95", "Plan değişimi", "Uçtan uca p50 / p95"],
            rows,
        ))
    cont_raw, cont_win = results.get(2, []), results.get(3, [])
    if cont_raw or cont_win:
        total = lambda rows, key: sum(int(_f(r[key]) or 0) for r in rows)  # noqa: E731
        out += ["", "**Süreklilik (seçilen koşuların toplamı):**", ""]
        out.append(md_table(
            ["Eksik seq", "Tekrar seq", "Kaydı olmayan sim sn", "Gelmeyen pencere", "Tekrar gelen pencere", "İç eksik pencere"],
            [[str(total(cont_raw, "eksik_seq")), str(total(cont_raw, "tekrar_seq")), str(total(cont_raw, "eksik_sim_sn")),
              str(total(cont_win, "eksik_pencere")), str(total(cont_win, "tekrar_gelen")), str(total(cont_win, "ic_eksik_pencere"))]],
        ))
    rejected = results.get(6, [])
    out += ["", f"**Reddedilen mesaj (seçilen koşular):** {sum(int(r['secilen_kosulardan']) for r in rejected)}"]
    return "\n".join(out) + "\n"


def _f(value: str | None) -> float | None:
    if value in (None, "", "\\N"):
        return None
    return float(value)


# --- Grafikler ----------------------------------------------------------------------------------


def _style_axes(ax) -> None:
    from matplotlib.ticker import FuncFormatter

    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: tr_num(v, 0 if float(v).is_integer() else 1)))
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(TEXT_2)
    ax.tick_params(colors=TEXT_2, labelsize=9, length=0)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def plot_traffic(table: list[dict], rows: list[dict], out_dir: Path) -> list[Path]:
    """Gösterge başına bir PNG: senaryo grupları içinde sabit/adaptif çubukları, tohumlar nokta."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    scenarios = sorted({e["scenario"] for e in table}, key=lambda s: int(s[1:]))
    written = []
    width = 0.36
    for metric in METRICS:
        entries = {e["scenario"]: e for e in table if e["metric"] == metric.column}
        fig, ax = plt.subplots(figsize=(7.2, 4.2), dpi=150)
        top = 0.0
        for i, mode in enumerate(MODES):
            offset = (i - 0.5) * (width + 0.04)  # çubuklar arasında boşluk
            xs = [k + offset for k in range(len(scenarios))]
            means = [entries[s][f"{mode}_mean"] for s in scenarios]
            ax.bar(xs, means, width=width, color=MODE_COLOR[mode], label=MODE_LABEL[mode], zorder=2)
            for x, scenario, mean in zip(xs, scenarios, means):
                seeds = [r[metric.column] for r in rows if r["scenario"] == scenario and r["mode"] == mode]
                ax.scatter([x] * len(seeds), seeds, s=14, color="white", edgecolors=TEXT, linewidths=0.8, zorder=3)
                top = max([top, mean, *seeds])
                if not math.isnan(mean):
                    # Etiket, çubuğun ve tohum noktalarının üstünde: noktalarla çakışmaz
                    ax.annotate(tr_num(mean, 1), (x, max([mean, *seeds])), xytext=(0, 5), textcoords="offset points",
                                ha="center", va="bottom", fontsize=8, color=TEXT)
        for k, scenario in enumerate(scenarios):
            change = entries[scenario]["change_pct"]
            ax.annotate(f"değişim {tr_pct(change)}", (k, top * 1.12), ha="center", fontsize=8.5, color=TEXT_2)
        ax.set_ylim(0, top * 1.22 if top > 0 else 1)
        ax.set_xticks(range(len(scenarios)), scenarios)
        ax.set_ylabel(metric.unit, color=TEXT_2, fontsize=9)
        better = "düşük olan iyi" if metric.lower_is_better else "yüksek olan iyi"
        ax.set_title(f"{metric.label} ({metric.unit}), {better}", loc="left", fontsize=11, color=TEXT)
        _style_axes(ax)
        ax.legend(frameon=False, fontsize=9, loc="upper left", bbox_to_anchor=(0, -0.08), ncol=2)
        fig.text(0.01, 0.01, "Çubuk: tohum ortalaması · nokta: tek tohum", fontsize=7.5, color=TEXT_2)
        fig.tight_layout()
        path = out_dir / f"trafik_{metric.file}.png"
        fig.savefig(path, facecolor="white")
        plt.close(fig)
        written.append(path)
    return written


def plot_latency(summary: list[dict], out_dir: Path) -> Path | None:
    """Mod başına gecikmeler (sn): çubuk p50, çizgi ucu p95. Hepsi aynı birimde, tek eksen."""
    if not summary:
        return None
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    groups = (("aktarim", "Kafka → ClickHouse\naktarım"), ("isleme_tam", "İşleme\n(tam pencere)"), ("uctan_uca", "Uçtan uca\n(plan uygulanana dek)"))
    by_mode = {r["mod"]: r for r in summary}
    fig, ax = plt.subplots(figsize=(7.2, 4.2), dpi=150)
    width = 0.36
    for i, mode in enumerate(MODES):
        r = by_mode.get(mode)
        if r is None:
            continue
        offset = (i - 0.5) * (width + 0.04)
        for k, (key, _) in enumerate(groups):
            p50, p95 = _f(r[f"{key}_p50"]), _f(r[f"{key}_p95"])
            p50 = p50 / 1000 if p50 is not None else None  # ms → sn
            p95 = p95 / 1000 if p95 is not None else None
            x = k + offset
            if p50 is None:
                ax.annotate("oluşmaz", (x, 0), xytext=(0, 3), textcoords="offset points", ha="center",
                            fontsize=8, color=TEXT_2, rotation=90, va="bottom")
                continue
            ax.bar(x, p50, width=width, color=MODE_COLOR[mode], label=MODE_LABEL[mode] if k == 0 else None, zorder=2)
            if p95 is not None:
                ax.plot([x, x], [p50, p95], color=TEXT, linewidth=1.2, zorder=3)
                ax.plot([x - width / 4, x + width / 4], [p95, p95], color=TEXT, linewidth=1.2, zorder=3)
            ax.annotate(tr_num(p50, 1), (x, max(p50, p95 or 0)), xytext=(0, 4), textcoords="offset points",
                        ha="center", va="bottom", fontsize=8, color=TEXT)
    ax.set_xticks(range(len(groups)), [g[1] for g in groups])
    ax.set_ylabel("sn", color=TEXT_2, fontsize=9)
    ax.set_title("Sistem gecikmesi (sn), mod başına: çubuk ortanca, çizgi ucu p95", loc="left", fontsize=11, color=TEXT)
    _style_axes(ax)
    ax.legend(frameon=False, fontsize=9, loc="upper left")
    fig.tight_layout()
    path = out_dir / "sistem_gecikme.png"
    fig.savefig(path, facecolor="white")
    plt.close(fig)
    return path


# --- Ana akış -----------------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--trafik", type=Path, default=ROOT / "analysis" / "data" / "traffic_metrics.csv",
                        help="A'nın koşu başına trafik CSV'si")
    parser.add_argument("--cikti", type=Path, default=ROOT / "results" / "analiz", help="çıktı klasörü")
    parser.add_argument("--kosular", default=r"^s[0-9]+_(fixed|adaptive)_[0-9]+",
                        help="hangi koşular (düzenli ifade; trafik CSV'sine ve ClickHouse'a aynı uygulanır)")
    parser.add_argument("--sistem-yok", action="store_true", help="ClickHouse'a bağlanma, yalnız trafik tabloları")
    parser.add_argument("--tripinfo", type=Path, default=ROOT / "results",
                        help="koşu klasörlerinin bulunduğu yer (<klasör>/<run_id>/tripinfo.xml), aynı araçlar için")
    parser.add_argument("--ayni-arac-yok", action="store_true", help="aynı araçlar karşılaştırmasını yapma")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        runs_re = re.compile(args.kosular)
    except re.error as exc:
        raise SystemExit(f"--kosular geçerli bir düzenli ifade değil: {exc}") from None
    out_dir: Path = args.cikti
    out_dir.mkdir(parents=True, exist_ok=True)

    rows = load_traffic(args.trafik, runs_re)
    table, warnings = summarize(rows)
    write_csv(out_dir / "trafik_karsilastirma.csv", table)
    markdown = ["# Sonuçlar", "", f"Kaynak: `{args.trafik.name}` ({len(rows)} koşu), koşu deseni `{args.kosular}`.", ""]
    markdown.append(traffic_markdown(table, warnings))
    written = [out_dir / "trafik_karsilastirma.csv", *plot_traffic(table, rows, out_dir)]

    if not args.ayni_arac_yok:
        per_seed, paired, paired_warnings = paired_trips(rows, args.tripinfo)
        if per_seed:
            write_csv(out_dir / "trafik_ayni_araclar.csv", paired)
            write_csv(out_dir / "trafik_ayni_araclar_tohum.csv", per_seed)
            written += [out_dir / "trafik_ayni_araclar.csv", out_dir / "trafik_ayni_araclar_tohum.csv"]
        markdown.append(paired_markdown(per_seed, paired, paired_warnings))
        warnings += paired_warnings
        if not per_seed:
            warnings.append("aynı araçlar karşılaştırması yapılmadı: tripinfo.xml bulunamadı")

    if not args.sistem_yok:
        results: dict[int, list[dict]] = {}
        for number, sql in sorted(split_sql(SQL_FILE).items()):
            name = SYSTEM_QUERIES.get(number)
            if name is None:
                continue
            results[number] = clickhouse_query(sql, {"runs": args.kosular})
            if results[number]:
                write_csv(out_dir / f"{name}.csv", results[number])
                written.append(out_dir / f"{name}.csv")
        traffic_runs = {r["run_id"] for r in rows}
        system_runs = {r["run_id"] for r in results.get(1, [])}
        if traffic_runs != system_runs:
            only_traffic = sorted(traffic_runs - system_runs)
            only_system = sorted(system_runs - traffic_runs)
            warnings_sys = []
            if only_traffic:
                warnings_sys.append(f"ClickHouse'ta olmayan koşular ({len(only_traffic)}): {', '.join(only_traffic)}")
            if only_system:
                warnings_sys.append(f"Trafik CSV'sinde olmayan koşular ({len(only_system)}): {', '.join(only_system)}")
            markdown += ["", "**Koşu eşleşmesi:** trafik ve sistem metrikleri aynı koşulardan gelmiyor.", ""]
            markdown += [f"- {w}" for w in warnings_sys]
            warnings += warnings_sys
        markdown += ["", system_markdown(results)]
        latency = plot_latency(results.get(5, []), out_dir)
        if latency:
            written.append(latency)

    (out_dir / "sonuclar.md").write_text("\n".join(markdown), encoding="utf-8")
    written.append(out_dir / "sonuclar.md")

    print(f"{len(rows)} koşu okundu; çıktılar: {out_dir}")
    for path in written:
        print(f"  {path.name}")
    for warning in warnings:
        print(f"Uyarı: {warning}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
