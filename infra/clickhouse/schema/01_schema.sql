-- ClickHouse şeması: Kafka'daki üç topic'i tablolara aktarır.
-- clickhouse-init servisi bu dosyayı her `docker compose up`'ta .env'deki veritabanında çalıştırır;
-- her komut IF NOT EXISTS olduğu için tekrar çalışması zararsızdır. Var olan bir tabloyu değiştirmek
-- için tablo elle silinip yeniden oluşturulmalıdır (README > ClickHouse).
--
-- Akış: Kafka topic -> kafka_* tablosu (Kafka motoru, yalnızca okur) -> mv_* (materialized view)
--       -> asıl tablo (MergeTree).
-- __KAFKA_BOOTSTRAP__ ve __TOPIC_*__ yer tutucularını clickhouse-init .env'deki değerlerle doldurur
-- (önce değerin yalnızca harf, rakam ve . _ - : karakterlerinden oluştuğunu denetler).
-- Tüketici grubu adları sabittir; ClickHouse okuduğu yeri Kafka'da bu gruplarla saklar.
--
-- Her asıl tabloda ingested_at: satırın ClickHouse'a yazıldığı an (UTC, ms). İşleme gecikmesi
-- = ingested_at - min_produced_at (docs/sozlesme.md > Gecikme ölçümü).
--
-- Bozuk JSON ya da gerekli alanı eksik mesaj atılmaz, kafka_rejected tablosuna yazılır; böylece
-- sessizce kaybolmaz. Geçerlilik kuralı Spark'takiyle aynıdır (streaming/stream.py > parse_records).

-- ---------------------------------------------------------------- traffic.raw
CREATE TABLE IF NOT EXISTS traffic_raw
(
    run_id       LowCardinality(String),
    junction_id  LowCardinality(String),
    sim_time     Float64,
    seq          Nullable(Int64),
    produced_at  Int64,                      -- ms, Unix UTC
    queue        Int32,
    waiting      Float64,                    -- toplam saniye
    speed        Float64,                    -- m/s
    occupancy    Float64,                    -- yüzde 0-100
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_time);

-- Bozuk ya da eksik mesajlar (üç topic için ortak)
CREATE TABLE IF NOT EXISTS kafka_rejected
(
    topic        LowCardinality(String),
    raw_message  String,
    error        String,
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (topic, ingested_at);

-- Kafka motoru tablosu: sorgulanmaz, yalnızca materialized view'lar okur.
-- Alanlar Nullable: eksik alan NULL gelsin ve doğrulamada yakalansın (0'a dönüşüp sessizce geçmesin).
-- handle_error_mode = stream: ayrıştırılamayan mesaj tüketiciyi durdurmaz; _error ve _raw_message dolar.
-- flush 1000 ms: varsayılan 7,5 sn işleme gecikmesi ölçümünü şişirirdi.
CREATE TABLE IF NOT EXISTS kafka_traffic_raw
(
    run_id       Nullable(String),
    junction_id  Nullable(String),
    sim_time     Nullable(Float64),
    seq          Nullable(Int64),
    produced_at  Nullable(Int64),
    queue        Nullable(Int32),
    waiting      Nullable(Float64),
    speed        Nullable(Float64),
    occupancy    Nullable(Float64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_TRAFFIC_RAW__',
         kafka_group_name = 'clickhouse_traffic_raw',
         kafka_format = 'JSONEachRow',
         kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_traffic_raw TO traffic_raw AS
SELECT
    assumeNotNull(run_id)      AS run_id,
    assumeNotNull(junction_id) AS junction_id,
    assumeNotNull(sim_time)    AS sim_time,
    seq,
    assumeNotNull(produced_at) AS produced_at,
    assumeNotNull(queue)       AS queue,
    assumeNotNull(waiting)     AS waiting,
    assumeNotNull(speed)       AS speed,
    assumeNotNull(occupancy)   AS occupancy
FROM kafka_traffic_raw AS k
-- Koşulda k. öneki şart: önek olmadan ClickHouse, SELECT'teki takma adı (assumeNotNull(...) AS ad)
-- kullanır ve "IS NOT NULL" denetimi hiçbir zaman yakalamaz.
WHERE k._error = ''
  AND k.run_id IS NOT NULL AND k.junction_id IS NOT NULL
  AND k.sim_time IS NOT NULL AND k.sim_time >= 0
  AND k.produced_at IS NOT NULL
  AND k.queue IS NOT NULL AND k.waiting IS NOT NULL
  AND k.speed IS NOT NULL AND k.occupancy IS NOT NULL;

-- Yukarıdaki koşulun tersi: ikisi birlikte her mesajı tam bir kez bir tabloya yazar.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_traffic_raw_rejected TO kafka_rejected AS
SELECT
    _topic AS topic,
    if(_error != '', _raw_message,
       formatRowNoNewline('JSONEachRow', run_id, junction_id, sim_time, seq, produced_at,
                          queue, waiting, speed, occupancy)) AS raw_message,
    if(_error != '', _error, 'eksik ya da geçersiz alan') AS error
FROM kafka_traffic_raw
WHERE NOT (_error = ''
  AND run_id IS NOT NULL AND junction_id IS NOT NULL
  AND sim_time IS NOT NULL AND sim_time >= 0
  AND produced_at IS NOT NULL
  AND queue IS NOT NULL AND waiting IS NOT NULL
  AND speed IS NOT NULL AND occupancy IS NOT NULL);

-- ---------------------------------------------------------------- traffic.metrics
-- Spark'ın Kafka'ya yazması "en az bir kez": çökme sonrası aynı pencere iki kez gelebilir.
-- Bu tablo gelen her kopyayı saklar (kaç tekrar olduğu görülebilsin); sorgular ve Grafana
-- tekrarsız görünüm olan traffic_metrics_dedup'u kullanır.
CREATE TABLE IF NOT EXISTS traffic_metrics
(
    run_id           LowCardinality(String),
    junction_id      LowCardinality(String),
    window_start     Float64,                -- simülasyon saniyesi
    window_end       Float64,
    avg_queue        Float64,
    avg_waiting      Float64,
    avg_speed        Float64,
    avg_occupancy    Float64,
    record_count     UInt32,
    min_produced_at  Int64,                  -- ms, Unix UTC
    ingested_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, window_start, ingested_at);

-- Mesajı B'nin Spark işi yazar ve biçimi testle doğrulanır; yine de bozuk mesaj tüketiciyi durdurmasın.
CREATE TABLE IF NOT EXISTS kafka_traffic_metrics
(
    run_id           Nullable(String),
    junction_id      Nullable(String),
    window_start     Nullable(Float64),
    window_end       Nullable(Float64),
    avg_queue        Nullable(Float64),
    avg_waiting      Nullable(Float64),
    avg_speed        Nullable(Float64),
    avg_occupancy    Nullable(Float64),
    record_count     Nullable(UInt32),
    min_produced_at  Nullable(Int64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_TRAFFIC_METRICS__',
         kafka_group_name = 'clickhouse_traffic_metrics',
         kafka_format = 'JSONEachRow',
         kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_traffic_metrics TO traffic_metrics AS
SELECT
    assumeNotNull(run_id)          AS run_id,
    assumeNotNull(junction_id)     AS junction_id,
    assumeNotNull(window_start)    AS window_start,
    assumeNotNull(window_end)      AS window_end,
    assumeNotNull(avg_queue)       AS avg_queue,
    assumeNotNull(avg_waiting)     AS avg_waiting,
    assumeNotNull(avg_speed)       AS avg_speed,
    assumeNotNull(avg_occupancy)   AS avg_occupancy,
    assumeNotNull(record_count)    AS record_count,
    assumeNotNull(min_produced_at) AS min_produced_at
FROM kafka_traffic_metrics AS k
-- Koşulda k. öneki şart: önek olmadan ClickHouse, SELECT'teki takma adı (assumeNotNull(...) AS ad)
-- kullanır ve "IS NOT NULL" denetimi hiçbir zaman yakalamaz.
WHERE k._error = ''
  AND k.run_id IS NOT NULL AND k.junction_id IS NOT NULL
  AND k.window_start IS NOT NULL AND k.window_end IS NOT NULL
  AND k.avg_queue IS NOT NULL AND k.avg_waiting IS NOT NULL
  AND k.avg_speed IS NOT NULL AND k.avg_occupancy IS NOT NULL
  AND k.record_count IS NOT NULL AND k.min_produced_at IS NOT NULL;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_traffic_metrics_rejected TO kafka_rejected AS
SELECT
    _topic AS topic,
    if(_error != '', _raw_message,
       formatRowNoNewline('JSONEachRow', run_id, junction_id, window_start, window_end, avg_queue,
                          avg_waiting, avg_speed, avg_occupancy, record_count, min_produced_at)) AS raw_message,
    if(_error != '', _error, 'eksik ya da geçersiz alan') AS error
FROM kafka_traffic_metrics
WHERE NOT (_error = ''
  AND run_id IS NOT NULL AND junction_id IS NOT NULL
  AND window_start IS NOT NULL AND window_end IS NOT NULL
  AND avg_queue IS NOT NULL AND avg_waiting IS NOT NULL
  AND avg_speed IS NOT NULL AND avg_occupancy IS NOT NULL
  AND record_count IS NOT NULL AND min_produced_at IS NOT NULL);

-- Tekrarsız pencereler: (koşu, kavşak, pencere başı) başına tek satır, İLK gelen kopya.
-- İlk kopya seçilir çünkü işleme gecikmesi (ingested_at - min_produced_at) ilk varışla ölçülür;
-- çökme sonrası geç gelen kopya gecikmeyi olduğundan büyük gösterirdi. Kopyaların değerleri aynıdır
-- (Spark aynı partiyi aynı girdiyle yeniden hesaplar). copies > 1 olan satırlar tekrarı gösterir.
-- processing_delay_ms = ilk varış (ms) - min_produced_at.
CREATE VIEW IF NOT EXISTS traffic_metrics_dedup AS
SELECT
    run_id,
    junction_id,
    window_start,
    first.1 AS window_end,
    first.2 AS avg_queue,
    first.3 AS avg_waiting,
    first.4 AS avg_speed,
    first.5 AS avg_occupancy,
    first.6 AS record_count,
    first.7 AS min_produced_at,
    first_ingested_at AS ingested_at,
    toUnixTimestamp64Milli(first_ingested_at) - first.7 AS processing_delay_ms,
    copies
FROM
(
    SELECT
        run_id,
        junction_id,
        window_start,
        argMin((window_end, avg_queue, avg_waiting, avg_speed, avg_occupancy, record_count,
                min_produced_at), ingested_at) AS first,
        min(ingested_at) AS first_ingested_at,
        count() AS copies
    FROM traffic_metrics
    GROUP BY run_id, junction_id, window_start
);

-- ---------------------------------------------------------------- signal.events
CREATE TABLE IF NOT EXISTS signal_events
(
    run_id         LowCardinality(String),
    junction_id    LowCardinality(String),
    plan_id        LowCardinality(String),
    sim_time       Float64,
    applied_at     Int64,                    -- ms, Unix UTC
    end_to_end_ms  Nullable(Int64),          -- koşu başındaki ilk olayda NULL
    ingested_at    DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_time);

CREATE TABLE IF NOT EXISTS kafka_signal_events
(
    run_id         Nullable(String),
    junction_id    Nullable(String),
    plan_id        Nullable(String),
    sim_time       Nullable(Float64),
    applied_at     Nullable(Int64),
    end_to_end_ms  Nullable(Int64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_SIGNAL_EVENTS__',
         kafka_group_name = 'clickhouse_signal_events',
         kafka_format = 'JSONEachRow',
         kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_signal_events TO signal_events AS
SELECT
    assumeNotNull(run_id)      AS run_id,
    assumeNotNull(junction_id) AS junction_id,
    assumeNotNull(plan_id)     AS plan_id,
    assumeNotNull(sim_time)    AS sim_time,
    assumeNotNull(applied_at)  AS applied_at,
    end_to_end_ms
FROM kafka_signal_events AS k
-- Koşulda k. öneki şart: önek olmadan ClickHouse, SELECT'teki takma adı (assumeNotNull(...) AS ad)
-- kullanır ve "IS NOT NULL" denetimi hiçbir zaman yakalamaz.
WHERE k._error = ''
  AND k.run_id IS NOT NULL AND k.junction_id IS NOT NULL AND k.plan_id IS NOT NULL
  AND k.sim_time IS NOT NULL AND k.applied_at IS NOT NULL;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_signal_events_rejected TO kafka_rejected AS
SELECT
    _topic AS topic,
    if(_error != '', _raw_message,
       formatRowNoNewline('JSONEachRow', run_id, junction_id, plan_id, sim_time, applied_at,
                          end_to_end_ms)) AS raw_message,
    if(_error != '', _error, 'eksik ya da geçersiz alan') AS error
FROM kafka_signal_events
WHERE NOT (_error = ''
  AND run_id IS NOT NULL AND junction_id IS NOT NULL AND plan_id IS NOT NULL
  AND sim_time IS NOT NULL AND applied_at IS NOT NULL);
