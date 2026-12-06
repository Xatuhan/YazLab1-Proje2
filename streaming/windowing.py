"""Kavşak ve koşu başına, simülasyon saatine (sim_time) göre pencere göstergeleri.

Neden Spark'ın hazır window() + withWatermark() değil:
Spark'ın watermark'ı bütün akış için tektir. sim_time her koşuda 0'dan başladığı için, bir koşu
watermark'ı ilerletince sonraki koşunun kayıtları "geç" sayılıp atılır (6 Aralık deneyi: ikinci
koşunun 6 penceresinin hiçbiri çıkmadı). Bu yüzden ilerleme (koşu, kavşak) başına ayrı tutulur:

* Pencere: [floor(sim_time / W) * W, +W). W simülasyon saniyesi; hız katsayısından etkilenmez.
* Kapanış: bir (koşu, kavşak) için görülen en büyük sim_time, pencere sonu + gecikme payını
  (lateness) geçince pencere bir kez yazılır.
* Geç kayıt: zaten yazılmış bir pencereye düşen kayıt atılır.
* Koşu sonu: (koşu, kavşak) için idle_timeout boyunca (duvar saati) kayıt gelmezse açık pencereler
  yazılır ve durum silinir. Böylece son pencere de çıkar ve durum sınırsız büyümez.

Durum Spark'ın checkpoint'ine yazılır (applyInPandasWithState); yeniden başlatmada kayıp ya da çift
sayım olmaz. Bu modül karar vermez; yalnızca gösterge hesaplar (PDF madde 4).
"""
import json
import math

import pandas as pd
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

# docs/sozlesme.md > traffic.metrics (alan sırası sözleşmeyle aynı)
METRICS_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("junction_id", StringType()),
    StructField("window_start", DoubleType()),
    StructField("window_end", DoubleType()),
    StructField("avg_queue", DoubleType()),
    StructField("avg_waiting", DoubleType()),
    StructField("avg_speed", DoubleType()),
    StructField("avg_occupancy", DoubleType()),
    StructField("record_count", LongType()),
    StructField("min_produced_at", LongType()),
])
METRIC_COLUMNS = [f.name for f in METRICS_SCHEMA.fields]

# (koşu, kavşak) başına durum. Açık pencereler JSON metin olarak tutulur:
# [[window_start, sum_queue, sum_waiting, sum_speed, sum_occupancy, count, min_produced_at], ...]
STATE_SCHEMA = StructType([
    StructField("open_windows", StringType()),
    StructField("max_sim_time", DoubleType()),
    StructField("closed_until", DoubleType()),
])

_VALUES = ["queue", "waiting", "speed", "occupancy"]


class WindowAccumulator:
    """Tek bir (koşu, kavşak) için açık pencereler. Spark'tan bağımsız; tek başına test edilir."""

    def __init__(self, window_s, lateness_s, state=None):
        if window_s <= 0 or lateness_s < 0:
            raise ValueError("Pencere süresi > 0, gecikme payı >= 0 olmalı")
        self.window_s = float(window_s)
        self.lateness_s = float(lateness_s)
        self.open = {}               # window_start -> [sq, sw, ss, so, n, min_pa]
        self.max_sim_time = -math.inf
        self.closed_until = -math.inf  # bu andan önceki pencereler yazıldı
        if state is not None:
            open_json, max_sim, closed = state
            for w in json.loads(open_json):
                self.open[float(w[0])] = [float(w[1]), float(w[2]), float(w[3]), float(w[4]),
                                          int(w[5]), int(w[6])]
            self.max_sim_time = max_sim
            self.closed_until = closed

    def to_state(self):
        rows = [[ws] + vals for ws, vals in sorted(self.open.items())]
        return (json.dumps(rows), self.max_sim_time, self.closed_until)

    def add(self, pdf):
        """Kayıtları ekler. Geç kalıp atılan kayıt sayısını döndürür."""
        if pdf.empty:
            return 0
        ws = (pdf["sim_time"] // self.window_s) * self.window_s
        late = ws < self.closed_until
        ok = pdf[~late].assign(ws=ws[~late])
        self.max_sim_time = max(self.max_sim_time, float(pdf["sim_time"].max()))
        if not ok.empty:
            agg = ok.groupby("ws").agg(
                sq=("queue", "sum"), sw=("waiting", "sum"), ss=("speed", "sum"),
                so=("occupancy", "sum"), n=("sim_time", "size"), mp=("produced_at", "min"))
            for w, r in agg.iterrows():
                cur = self.open.get(float(w))
                if cur is None:
                    self.open[float(w)] = [float(r.sq), float(r.sw), float(r.ss), float(r.so),
                                           int(r.n), int(r.mp)]
                else:
                    cur[0] += float(r.sq)
                    cur[1] += float(r.sw)
                    cur[2] += float(r.ss)
                    cur[3] += float(r.so)
                    cur[4] += int(r.n)
                    cur[5] = min(cur[5], int(r.mp))
        return int(late.sum())

    def pop_closed(self):
        """Kapanış koşulunu sağlayan pencereleri çıkarır (sim_time sırasıyla)."""
        ready = [w for w in sorted(self.open)
                 if w + self.window_s + self.lateness_s <= self.max_sim_time]
        return self._pop(ready)

    def pop_all(self):
        """Koşu sonu: açık pencerelerin hepsini çıkarır."""
        return self._pop(sorted(self.open))

    def _pop(self, starts):
        out = []
        for w in starts:
            sq, sw, ss, so, n, mp = self.open.pop(w)
            out.append((w, w + self.window_s, sq / n, sw / n, ss / n, so / n, n, mp))
            self.closed_until = max(self.closed_until, w + self.window_s)
        return out


def _state_func(window_s, lateness_s, idle_timeout_ms):
    def func(key, pdfs, state):
        run_id, junction_id = key
        acc = WindowAccumulator(window_s, lateness_s, state.get if state.exists else None)
        if state.hasTimedOut:
            rows = acc.pop_all()
            state.remove()
        else:
            for pdf in pdfs:
                acc.add(pdf[["sim_time", "produced_at"] + _VALUES])
            rows = acc.pop_closed()
            state.update(acc.to_state())
            # Her kayıtta süre yeniden başlar; kayıt kesilince koşu bitmiş sayılır.
            state.setTimeoutDuration(idle_timeout_ms)
        if rows:
            out = pd.DataFrame(rows, columns=METRIC_COLUMNS[2:])
            out.insert(0, "junction_id", junction_id)
            out.insert(0, "run_id", run_id)
            yield out[METRIC_COLUMNS]
    return func


def window_metrics(records, window_s, lateness_s, idle_timeout_s):
    """records: traffic.raw şemasında doğrulanmış akış. Dönüş: traffic.metrics şemasında akış."""
    return (records
            .groupBy("run_id", "junction_id")
            .applyInPandasWithState(
                _state_func(float(window_s), float(lateness_s), int(float(idle_timeout_s) * 1000)),
                outputStructType=METRICS_SCHEMA,
                stateStructType=STATE_SCHEMA,
                outputMode="append",
                timeoutConf=GroupStateTimeout.ProcessingTimeTimeout))
