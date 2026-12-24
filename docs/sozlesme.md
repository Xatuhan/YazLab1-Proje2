# Ortak Sözleşme: Kafka Mesajları

> **Durum: Onaylandı (22 Aralık).** Bu dosya yalnızca iki tarafın onayıyla değişir.

A'nın kodu (simülasyon, üretici, karar servisi, koşucu) ile B'nin kodu (Spark, ClickHouse, Grafana)
birbirini doğrudan çağırmaz; yalnızca aşağıdaki dört Kafka topic'i üzerinden konuşur. Bu dosya topic
adlarını ve mesaj biçimini tanımlar. İki tarafın kodu da buna uyar.

## Veri akışı

```
SUMO ─TraCI─► A: koşucu/üretici ──traffic.raw──► B: Spark ──traffic.metrics──► A: karar servisi
                    ▲                                                │
                    └──────────────signal.commands───────────────────┘
              A: koşucu ──signal.events──► B: ClickHouse ──► Grafana
                       (traffic.raw ve traffic.metrics de ClickHouse'a yazılır)
```

Karar servisi SUMO'ya doğrudan bağlanmaz: komutu `signal.commands` ile koşucuya, koşucu da TraCI ile
SUMO'ya iletir. Spark karar vermez; yalnızca gösterge hesaplar (PDF madde 4).

## Genel kurallar

| Kural | Değer |
|---|---|
| Biçim | Her mesaj tek bir kayıt; JSON, UTF-8 |
| Alan adları | İngilizce, küçük harf, alt çizgili (`snake_case`); Türkçe karakter yok |
| Duvar saati (`*_at`) | Unix zamanı, UTC, **milisaniye**, tam sayı |
| Simülasyon zamanı (`sim_time`, `window_start`, `window_end`) | Simülasyon **saniyesi**, ondalıklı sayı |
| Mesaj anahtarı (key) | `junction_id` (aynı kavşağın mesajları sırasını korur) |
| Topic adları | Kodda yazılmaz; `.env` dosyasından okunur |

## Ortak alanlar

| Alan | Tip | Açıklama |
|---|---|---|
| `run_id` | string | Koşu kimliği: `senaryo_mod_tohum[_etiket]`, en çok 64 karakter; ör. `s2_adaptive_1`, `s2_adaptive_1_b18`. Mod: `fixed` ya da `adaptive`. Etiket isteğe bağlıdır; harf, rakam ve `_ . : -` içerebilir |
| `junction_id` | string | Mantıksal kavşak adı: `K1`, `K2`, `K3`. SUMO kimliğiyle eşleşmesi `config/network.yaml` dosyasında |

## 1. `traffic.raw`

Yazan: A (üretici) · Okuyan: B (Spark, ClickHouse) · Her örneklemede kavşak başına bir mesaj.
Örnekleme her simülasyon saniyesinde bir kez yapılır (`config/simulation.yaml`,
`raw_sample_interval_seconds`). Bu yüzden 60 saniyelik bir pencerede kavşak başına ~60 kayıt olur.
"Gelen şeritler", `config/network.yaml`'da her kavşak için `incoming_lanes` altında listelenir.

| Alan | Tip | Birim / açıklama |
|---|---|---|
| `run_id` | string | Ortak alan |
| `junction_id` | string | Ortak alan |
| `sim_time` | number | Simülasyon saniyesi |
| `seq` | integer | Koşu başına 0'dan başlayıp her mesajda 1 artan tek sayaç (tüm kavşaklar için ortak). Kayıp mesajı yakalamaya yarar |
| `produced_at` | integer | Mesajın gönderildiği an (ms). Gecikme ölçümünün başlangıcı |
| `queue` | integer | Kavşağın gelen şeritlerinde duran araç sayısının toplamı |
| `waiting` | number | Gelen şeritlerdeki araçların bekleme sürelerinin **toplamı**, saniye (TraCI şerit bekleme süresi, şeritler toplanır). Kuyruk uzadıkça büyür; eşikler de toplam saniye üzerinden konur |
| `speed` | number | Gelen şeritlerdeki ortalama hız, m/s |
| `occupancy` | number | Gelen şeritlerin doluluğu, **yüzde (0–100)**, şerit uzunluğuyla ağırlıklı: `100 × Σ(şerit doluluğu × şerit uzunluğu) / Σ(şerit uzunluğu)`. TraCI şerit doluluğunu 0–1 oranı olarak verir (SUMO 1.29'da ölçüldü), üretici yüzdeye çevirir. Ayar `config/simulation.yaml`'da |

```json
{"run_id":"s2_adaptive_1","junction_id":"K1","sim_time":605.0,"seq":1812,
 "produced_at":1765000000123,"queue":7,"waiting":42.5,"speed":3.8,"occupancy":21.4}
```

## 2. `traffic.metrics`

Yazan: B (Spark) · Okuyan: A (karar servisi), B (ClickHouse) · Kavşak başına, pencere başına bir mesaj.

| Alan | Tip | Birim / açıklama |
|---|---|---|
| `run_id` | string | Ortak alan |
| `junction_id` | string | Ortak alan |
| `window_start` | number | Pencere başlangıcı, simülasyon saniyesi |
| `window_end` | number | Pencere bitişi, simülasyon saniyesi |
| `avg_queue` | number | Penceredeki `queue` ortalaması |
| `avg_waiting` | number | Penceredeki `waiting` ortalaması |
| `avg_speed` | number | Penceredeki `speed` ortalaması |
| `avg_occupancy` | number | Penceredeki `occupancy` ortalaması |
| `record_count` | integer | Penceredeki ham kayıt sayısı |
| `min_produced_at` | integer | Penceredeki en eski `produced_at` (ms). Gecikme zincirini taşır |

```json
{"run_id":"s2_adaptive_1","junction_id":"K1","window_start":600.0,"window_end":660.0,
 "avg_queue":6.2,"avg_waiting":39.1,"avg_speed":4.1,"avg_occupancy":19.8,
 "record_count":60,"min_produced_at":1765000000123}
```

Pencereler simülasyon saatine (`sim_time`) göre kurulur; böylece hız katsayısından etkilenmez ve her
koşuda aynı olur. Pencere süresi `.env` dosyasından gelir.

## 3. `signal.commands`

Yazan: A (karar servisi) · Okuyan: A (koşucu) · Plan değişikliği kararı başına bir mesaj.

| Alan | Tip | Birim / açıklama |
|---|---|---|
| `run_id` | string | Ortak alan |
| `junction_id` | string | Ortak alan |
| `plan_id` | string | Uygulanacak planın kimliği (SUMO'daki program kimliği) |
| `level` | string | Yoğunluk düzeyi: `low`, `medium` ya da `high` |
| `decided_at` | integer | Kararın verildiği an (ms) |
| `source_produced_at` | integer | Kararın dayandığı penceredeki `min_produced_at` (ms) |

```json
{"run_id":"s2_adaptive_1","junction_id":"K1","plan_id":"anayol","level":"high",
 "decided_at":1765000012400,"source_produced_at":1765000000123}
```

## 4. `signal.events`

Yazan: A (koşucu) · Okuyan: B (ClickHouse) · Bir plan uygulandığında bir mesaj.

| Alan | Tip | Birim / açıklama |
|---|---|---|
| `run_id` | string | Ortak alan |
| `junction_id` | string | Ortak alan |
| `plan_id` | string | Uygulanan plan |
| `sim_time` | number | Planın uygulandığı simülasyon saniyesi |
| `applied_at` | integer | Planın uygulandığı an (ms) |
| `end_to_end_ms` | integer ya da `null` | `applied_at − source_produced_at` (ms) |

```json
{"run_id":"s2_adaptive_1","junction_id":"K1","plan_id":"anayol","sim_time":668.0,
 "applied_at":1765000012950,"end_to_end_ms":12827}
```

Koşunun başında her kavşağın başlangıç planı da bir olay olarak yazılır; böylece sabit modda da
dashboard'da "seçili plan" görünür. Bu olayda komut olmadığı için `end_to_end_ms` değeri `null` olur.

## Gecikme ölçümü (PDF madde 7, 8)

1. Üretici her ham kayda `produced_at` yazar.
2. Spark penceredeki en eski değeri `min_produced_at` olarak taşır.
3. Karar servisi bunu komuta `source_produced_at` olarak koyar.
4. Koşucu planı uygulayınca `end_to_end_ms = applied_at − source_produced_at` yazar.

Bu uçtan uca gecikme yalnızca adaptif modda oluşur. İki modda da ölçülen **işleme gecikmesi** ise
ClickHouse'a varış anı − `min_produced_at` olarak hesaplanır.

## Onay listesi

| # | Madde | Karar | A |
|---|---|---|---|
| 1 | Topic adları | `traffic.raw`, `traffic.metrics`, `signal.commands`, `signal.events` | Evet (22 Aralık) |
| 2 | `junction_id` | Mantıksal ad `K1`–`K3`; eşleşme `config/network.yaml` | Evet (6 Aralık; dosya `feature/a-simulation` dalında) |
| 3 | `run_id` | `senaryo_mod_tohum[_etiket]`, en çok 64 karakter; ör. `s2_adaptive_1` | Evet (22 Aralık) |
| 4 | `seq` | Koşu başına tek sayaç, 0'dan artar | Evet (22 Aralık) |
| 5 | Birimler | `queue` adet, `speed` m/s, `waiting` toplam saniye, `occupancy` yüzde 0–100 | Evet (6 Aralık; `occupancy` TraCI'de 0–1 ölçüldü, üretici yüzdeye çevirir) |
| 6 | Pencere zamanı | `window_start` / `window_end` simülasyon saniyesi (ms kuralının istisnası) | Evet (22 Aralık) |
| 7 | `level` | `low`, `medium`, `high` | Evet (22 Aralık) |
| 8 | Başlangıç olayı | `end_to_end_ms` = `null` | Evet (22 Aralık) |
