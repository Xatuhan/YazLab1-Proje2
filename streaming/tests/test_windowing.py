"""Pencere göstergelerinin testleri. Spark konteynerinde çalışır (README > Testler).

Elle denemenin kanıtlayamadıkları:
* Beklenen değerler örnek dosyadan elle hesaplanan tabloyla birebir aynı (sayı hatası yok).
* Ardışık iki koşuda (sim_time yine 0'dan) ikinci koşunun pencereleri atılmıyor.
* Her pencere tam bir kez yazılıyor; koşu bitince son pencere de süre aşımıyla çıkıyor.
* Kapanmış pencereye geç gelen kayıt sonucu değiştirmiyor.
"""
import json
import os
import shutil
import sys
import tempfile
import time
import unittest

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from windowing import WindowAccumulator  # noqa: E402

SAMPLE = os.environ.get("SAMPLE_PATH", "/opt/docs/ornek_raw.jsonl")

# Örnek dosyanın (docs/ornek_raw.jsonl) 60 sn pencereleri, elle hesaplandı.
# (kavşak, pencere başı): (kuyruk, bekleme, hız, doluluk, kayıt, en erken produced_at)
EXPECTED = {
    ("K1", 0.0): (4, 20, 8, 10, 3, 1765000002000),
    ("K1", 60.0): (10, 50, 2, 25, 3, 1765000014000),
    ("K2", 0.0): (1, 5, 12, 4, 3, 1765000002001),
    ("K2", 60.0): (3, 15, 9, 8, 3, 1765000014001),
    ("K3", 0.0): (2, 6, 11, 4, 3, 1765000002002),
    ("K3", 60.0): (2, 6, 11, 4, 3, 1765000014002),
}


def load_sample():
    with open(SAMPLE, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def frame(rows):
    return pd.DataFrame(rows)[["sim_time", "produced_at", "queue", "waiting", "speed", "occupancy"]]


class AccumulatorTest(unittest.TestCase):
    """Spark'sız, saf hesap testleri."""

    def k1(self):
        return [r for r in load_sample() if r["junction_id"] == "K1"]

    def test_pencere_ortalamalari(self):
        acc = WindowAccumulator(60, 5)
        acc.add(frame(self.k1()))
        # En büyük sim_time 110: 0-60 kapanır (60+5 <= 110), 60-120 açık kalır
        closed = acc.pop_closed()
        self.assertEqual([c[0] for c in closed], [0.0])
        rest = acc.pop_all()
        for ws, we, q, w, s, o, n, mp in closed + rest:
            self.assertEqual(we - ws, 60.0)
            self.assertEqual((q, w, s, o, n, mp), EXPECTED[("K1", ws)])

    def test_gec_kayit_atilir(self):
        acc = WindowAccumulator(60, 5)
        acc.add(frame(self.k1()))
        acc.pop_closed()                       # 0-60 yazıldı
        late = dict(self.k1()[0], sim_time=20.0, queue=1000)
        self.assertEqual(acc.add(frame([late])), 1)
        self.assertNotIn(0.0, acc.open)

    def test_durum_gidip_gelince_ayni(self):
        acc = WindowAccumulator(60, 5)
        acc.add(frame(self.k1()[:4]))
        again = WindowAccumulator(60, 5, acc.to_state())
        again.add(frame(self.k1()[4:]))
        res = {c[0]: c[2:] for c in again.pop_all()}
        self.assertEqual(res[0.0], EXPECTED[("K1", 0.0)])
        self.assertEqual(res[60.0], EXPECTED[("K1", 60.0)])

    def test_gecersiz_ayar(self):
        with self.assertRaises(ValueError):
            WindowAccumulator(0, 5)


class SparkStreamTest(unittest.TestCase):
    """Gerçek Spark akışı: dosya kaynağı, her dosya bir mikro parti."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("windowing-test")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_kafka_mesaj_bicimi(self):
        """traffic.metrics mesajı sözleşmedeki alanları, sırayı ve tipleri taşıyor (docs/sozlesme.md)."""
        from stream import to_kafka_messages
        from windowing import METRICS_SCHEMA

        contract = ["run_id", "junction_id", "window_start", "window_end", "avg_queue",
                    "avg_waiting", "avg_speed", "avg_occupancy", "record_count", "min_produced_at"]
        df = self.spark.createDataFrame(
            [("s2_adaptive_1", "K1", 600.0, 660.0, 6.2, 39.1, 4.1, 19.8, 60, 1765000000123)],
            METRICS_SCHEMA)
        (msg,) = to_kafka_messages(df).collect()
        self.assertEqual(msg.key, "K1")
        body = json.loads(msg.value)
        self.assertEqual(list(body), contract)
        self.assertEqual(body["window_start"], 600.0)
        self.assertIsInstance(body["avg_queue"], float)
        self.assertIsInstance(body["record_count"], int)
        self.assertEqual(body["min_produced_at"], 1765000000123)   # ms, kesinlik kaybı yok

    def test_iki_kosu_ve_kosu_sonu(self):
        from stream import parse_records
        from windowing import window_metrics

        tmp = tempfile.mkdtemp()
        src = os.path.join(tmp, "in")
        os.makedirs(src)
        # Dosyalar arası birkaç saniyeden uzun olmalı; yoksa koşu ortasında süre aşımı olur
        idle_s = 8
        try:
            # Kafka'dakiyle aynı yol: JSON metni -> parse_records
            raw = (self.spark.readStream.schema("value STRING").option("maxFilesPerTrigger", 1)
                   .text(src))
            metrics = window_metrics(parse_records(raw), 60, 5, idle_s)
            q = (metrics.writeStream.format("memory").queryName("m").outputMode("append")
                 .option("checkpointLocation", os.path.join(tmp, "chk"))
                 .trigger(processingTime="1 second").start())

            # Not: processAllAvailable() burada kullanılamaz. Süre aşımı ayarı yüzünden Spark veri
            # yokken de her tetikte boş parti çalıştırır (koşu sonunu yakalamak için gereken bu);
            # processAllAvailable "iş bitti" anını hiç görmez ve döner. Bunun yerine okunan satır
            # sayısı izlenir.
            seen = {}

            def wait_rows(total, timeout=120):
                end = time.time() + timeout
                while time.time() < end:
                    for p in q.recentProgress:
                        seen[p["batchId"]] = p["numInputRows"]
                    if sum(seen.values()) >= total:
                        return
                    time.sleep(0.2)
                self.fail(f"Spark {total} satırı {timeout} sn içinde okumadı: {sum(seen.values())}")

            sent = 0

            def put(name, lines):
                nonlocal sent
                p = os.path.join(tmp, name)
                with open(p, "w", encoding="utf-8") as f:
                    f.write("\n".join(lines))
                os.rename(p, os.path.join(src, name))   # dosya tek seferde görünür
                sent += len(lines)
                wait_rows(sent)

            rows = load_sample()
            put("01_kosu1.json", [json.dumps(r) for r in rows])
            # 0-60 penceresi kapanmış; bu geç kayıt atılmalı (kuyruk 1000 sonucu bozardı)
            put("02_gec.json", [json.dumps(dict(rows[0], sim_time=20.0, queue=1000, seq=900))])
            # İkinci koşu: sim_time yine 10'dan başlıyor
            put("03_kosu2.json", [json.dumps(dict(r, run_id="ornek_fixed_2")) for r in rows])
            # Bozuk kayıtlar: alanı eksik JSON ve JSON olmayan satır
            put("04_bozuk.json", [json.dumps({"run_id": "x"}), "bu json degil"])

            # Koşu sonu: kayıt kesildi, süre aşımı son pencereleri yazmalı
            deadline = time.time() + 60
            while time.time() < deadline:
                if self.spark.sql("select count(*) c from m").first().c >= 12:
                    break
                time.sleep(1)
            time.sleep(idle_s + 2)       # fazladan (çift) yazım olmadığını görmek için bekle
            out = self.spark.sql("select * from m").collect()
        finally:
            for active in self.spark.streams.active:
                active.stop()
            # Durdurulan sorgunun görevleri bitmeden checkpoint silinirse Spark yazma hatası loglar
            tracker = self.spark.sparkContext.statusTracker()
            end = time.time() + 30
            while tracker.getActiveJobsIds() and time.time() < end:
                time.sleep(0.2)
            shutil.rmtree(tmp, ignore_errors=True)

        got = {}
        for r in out:
            k = (r.run_id, r.junction_id, r.window_start)
            self.assertNotIn(k, got, f"pencere iki kez yazıldı: {k}")
            got[k] = r
        self.assertEqual(len(got), 12, sorted(got))
        for run in ("ornek_fixed_1", "ornek_fixed_2"):
            for (j, ws), exp in EXPECTED.items():
                r = got[(run, j, ws)]
                self.assertEqual(r.window_end, ws + 60)
                self.assertEqual((r.avg_queue, r.avg_waiting, r.avg_speed, r.avg_occupancy,
                                  r.record_count, r.min_produced_at), exp, (run, j, ws))


if __name__ == "__main__":
    unittest.main(verbosity=2)
