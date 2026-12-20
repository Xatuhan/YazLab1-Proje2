# 5. Yazılım Mimarisi, Veri Hattı ve İzleme

Simülasyondan gelen kavşak verisi dört Kafka topic'i üzerinden akar; Spark bu veriden pencere
göstergeleri üretir, ClickHouse her üç veri akışını saklar, Grafana bunları canlı gösterir. Bileşenler
birbirini doğrudan çağırmaz; mesaj biçimi `docs/sozlesme.md`'de iki tarafın onayıyla sabitlenmiştir.
Bütün servisler tek `docker-compose.yml` ile ayağa kalkar.

## 5.1 Genel mimari ve veri akışı

```mermaid
flowchart LR
    subgraph SIM["Simülasyon"]
        SUMO["SUMO 1.29<br/>Pendik, K1, K2, K3"]
        RUN["koşucu (runner)<br/>TraCI istemcisi"]
        SUMO <-->|TraCI| RUN
    end

    subgraph K["Kafka (KRaft)"]
        RAW[["traffic.raw"]]
        MET[["traffic.metrics"]]
        CMD[["signal.commands"]]
        EVT[["signal.events"]]
    end

    SPARK["Spark Structured Streaming<br/>60 sn pencere, kavşak başına"]
    DEC["karar servisi (decision)<br/>eşik kuralları"]
    CH[("ClickHouse")]
    GRA["Grafana"]
    ANA["analiz (compare.py)"]

    RUN -->|kavşak telemetrisi, 1 sn| RAW
    RAW --> SPARK
    SPARK -->|pencere göstergeleri| MET
    MET --> DEC
    DEC -->|plan kararı| CMD
    CMD --> RUN
    RUN -->|uygulanan plan| EVT

    RAW --> CH
    MET --> CH
    EVT --> CH
    CH --> GRA
    CH --> ANA
```

Sistem iki katmandan oluşur. **Analiz katmanı** (Spark) yalnızca gösterge hesaplar; **kontrol
katmanı** (karar servisi ve koşucu) plan seçer ve uygular. Spark hiçbir zaman karar vermez, karar
servisi hiçbir zaman SUMO'ya bağlanmaz. Bütün servisler birbirini doğrudan çağırmaz; yalnızca dört
Kafka topic'i üzerinden konuşur. Mesaj alanları ve tipleri `docs/sozlesme.md`'de sabitlenmiştir;
her mesajın anahtarı `junction_id`'dir, böylece bir kavşağın mesajları sırasını korur.

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | koşucu | Spark, ClickHouse | Kavşak başına simülasyon saniyesinde bir kayıt: kuyruk, bekleme, hız, doluluk, `produced_at` |
| `traffic.metrics` | Spark | karar servisi, ClickHouse | Kavşak başına 60 sn'lik pencere ortalamaları ve penceredeki ilk kaydın `min_produced_at` değeri |
| `signal.commands` | karar servisi | koşucu (yalnızca adaptif modda) | Kavşak ve seçilen plan, yoğunluk düzeyi, kararı tetikleyen ilk ölçümün zamanı |
| `signal.events` | koşucu | ClickHouse | Uygulanan plan, uygulandığı simülasyon saniyesi ve duvar saati, uçtan uca gecikme |

| Servis | Görev |
|---|---|
| `kafka`, `kafka-init` | Tek düğümlü Kafka (KRaft); `kafka-init` dört topic'i `.env`'deki adlarla açar |
| `spark` | Pencere göstergelerini hesaplar (5.3) |
| `decision` | Göstergeleri eşiklerle sınıflandırır, plan kararı yazar (bölüm 3) |
| `runner` | SUMO'yu TraCI ile adım adım ilerletir; telemetriyi üretir, kararları uygular |
| `clickhouse`, `clickhouse-init` | Üç akışı Kafka'dan kendisi okuyup saklar; `clickhouse-init` tabloları kurar (5.4) |
| `grafana` | Canlı dashboard, salt okunur kullanıcıyla (5.5) |
| `analysis` | Koşular bitince karşılaştırma tablolarını ve grafiklerini üretir (5.6) |

### Kontrol döngüsü

Adaptif modda bir plan değişikliği şu yolu izler:

```mermaid
sequenceDiagram
    participant S as SUMO
    participant R as Koşucu
    participant K as Kafka
    participant P as Spark
    participant D as Karar servisi
    R->>S: simulationStep (TraCI)
    R->>K: traffic.raw (kavşak başına, her simülasyon saniyesi)
    K->>P: kayıtlar
    P->>K: traffic.metrics (pencere kapanınca)
    K->>D: pencere göstergesi
    D->>D: düşük / orta / yüksek sınıflandırma, ardışık pencere ve minimum aralık kontrolü
    D->>K: signal.commands (plan değişecekse)
    R->>K: signal.commands yoklaması (beklemesiz)
    R->>S: trafficlight.setProgram (TraCI)
    R->>K: signal.events (uygulanan plan)
```

1. Koşucu her adımda `simulationStep` ile SUMO'yu bir simülasyon saniyesi ilerletir ve her kavşağın
   gelen şeritlerinden kuyruk, bekleme, hız ve doluluğu okuyup `traffic.raw`'a yazar.
2. Spark kayıtları kavşak başına 60 sn'lik pencerelerde toplar ve pencere kapanınca
   `traffic.metrics`'e yazar (5.3).
3. Karar servisi her pencereyi eşiklerle sınıflandırır; kural sağlanırsa (ör. iki ardışık yüksek
   pencere, son plan değişikliğinden bu yana en az 180 sn) `signal.commands`'a plan kararı yazar.
4. **Karar servisi SUMO'ya doğrudan bağlanmaz.** Koşucu her adımda `signal.commands`'ı beklemeden
   yoklar; gelen komutun kavşağını ve planını doğrular, planı TraCI'nin
   `trafficlight.setProgram` çağrısıyla SUMO'ya uygular ve uyguladığı planı `signal.events`'e yazar.
5. Sabit modda karar servisi komut göndermez, koşucu da `signal.commands`'ı dinlemez; iki modun tek
   farkı bu döngüdür.

Uçtan uca gecikme bu döngünün süresidir: kararı tetikleyen penceredeki ilk ölçümün üretildiği andan
planın uygulandığı ana kadar (5.7).


## 5.2 Kafka: mesaj kuyruğu

- **Kurulum:** Apache Kafka `4.3.2`, KRaft kipinde tek düğüm (ZooKeeper yok). Yerel kurulum için
  çoğaltma katsayısı `1`, topic başına bölüm sayısı `1` (`KAFKA_PARTITIONS`).
- **Topic'ler:** `traffic.raw`, `traffic.metrics`, `signal.commands`, `signal.events`. Adlar kodda
  yazılmaz, `.env`'den okunur; topic'ler yalnızca `kafka-init` servisiyle oluşturulur ve otomatik
  topic oluşturma kapalıdır (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`). Böylece yanlış yazılmış bir
  ad sessizce yeni bir topic açmaz.
- **Anahtar ve sıra:** Bütün mesajların anahtarı `junction_id`'dir. Kafka sırayı bölüm içinde
  korur; aynı kavşağın mesajları aynı bölüme düştüğü için kavşak başına sıra korunur.
- **Kalıcılık:** Kafka verisi `kafka-data` volume'unda, Spark'ın okuduğu konum `spark-checkpoint`
  volume'unda durur. İkisi birlikte saklanır; biri silinip öbürü kalırsa ofsetler uyuşmaz.
- **Ağ:** Konteynerler arası trafik Docker ağında (`kafka:9092`), bilgisayardan erişim yalnızca
  `127.0.0.1:9094`'ten. Kafka trafiği şifresizdir; bu, yalnızca yerel bilgisayarda çalışan bir
  kurulum için bilinçli bir kabuldür.

## 5.3 Spark Structured Streaming: pencere göstergeleri

`streaming/stream.py`, `traffic.raw`'ı okur; `streaming/windowing.py` her (koşu, kavşak) için
pencere göstergelerini hesaplar ve sonuç `traffic.metrics`'e yazılır. Spark karar vermez; yalnızca
gösterge hesaplar, plan seçimi karar servisindedir.

- **Pencere:** `[⌊sim_time / 60⌋ · 60, +60)` simülasyon saniyesi (`METRICS_WINDOW_SECONDS`).
  Pencere simülasyon saatine göre tanımlıdır; hız katsayısından etkilenmez. Saniyede bir örnekle
  pencere başına kavşak başına `60` ham kayıt düşer.
- **Göstergeler:** `avg_queue`, `avg_waiting`, `avg_speed`, `avg_occupancy`, `record_count` ve
  gecikme ölçümü için penceredeki en eski üretim zamanı `min_produced_at`.
- **Neden Spark'ın hazır `window()` + `withWatermark()` değil:** Spark'ta watermark bütün akış için
  tektir. `sim_time` her koşuda `0`'dan başladığı için bir koşu watermark'ı ilerletince sonraki
  koşunun kayıtları "geç" sayılıp atılıyordu (denemede ikinci koşunun 6 penceresinin hiçbiri
  çıkmadı). Bu yüzden ilerleme (koşu, kavşak) başına ayrı tutulur
  (`applyInPandasWithState`):
  - **Kapanış:** bir (koşu, kavşak) için görülen en büyük `sim_time`, pencere sonu + gecikme payını
    (`METRICS_LATENESS_SECONDS = 5`) geçince pencere bir kez yazılır.
  - **Geç kayıt:** zaten yazılmış bir pencereye düşen kayıt atılır.
  - **Koşu sonu:** bir (koşu, kavşak) için `30` saniye (duvar saati, `METRICS_IDLE_TIMEOUT_SECONDS`)
    kayıt gelmezse açık pencereler yazılır ve durum silinir. Böylece son pencere de çıkar ve Spark
    durumu sınırsız büyümez.
- **Çıkış kipi:** `append`. Her pencere kapandığında bir kez yazılır (sözleşme: pencere başına bir
  mesaj). Bedeli, pencere sonu + gecikme payı kadar beklemektir: `65` simülasyon saniyesi, hız
  katsayısı `5` ile yaklaşık `13` gerçek saniye.
- **Hata toleransı:** Okunan ofsetler ve açık pencereler checkpoint'e yazılır; Spark yeniden
  başladığında kaldığı yerden devam eder. Kafka'ya yazma "en az bir kez"dir: çökme sonrası aynı
  pencere iki kez gelebilir; bu ClickHouse tarafında ayıklanır (5.4).
- **Performans ayarları:** Tetik aralığı `2` sn (`METRICS_TRIGGER_SECONDS`); koşu sonu süre aşımı
  veri gelmese de bu aralıkla denetlenir. Durum karıştırma bölümü sayısı çekirdek sayısına eşit
  (`spark.sql.shuffle.partitions = 2`); varsayılan `200`'de her parti veri yokken de `200` görev
  açıyor, Spark boşta ~`%166` işlemci harcıyordu.
- **Girdi doğrulama:** `parse_records`, sözleşme şemasıyla ayrıştırır; bozuk JSON'u, eksik alanı ya
  da negatif `sim_time`'ı pencere hesabına almaz. Aynı kural ClickHouse'ta da uygulanır ve bozuk
  mesaj orada kayıt altına alınır (5.4).
- **Testler:** `streaming/tests/test_windowing.py` Spark konteynerinde çalışır (~1 dk). Örnek
  dosyanın pencerelerini elle hesaplanmış değerlerle karşılaştırır; art arda iki koşu, geç kayıt,
  bozuk kayıt, koşu sonunda son pencerenin yazılması, hiçbir pencerenin iki kez yazılmaması ve
  `traffic.metrics` mesajının sözleşmedeki alan, sıra ve tiplere uymasını denetler.

## 5.4 ClickHouse: zaman serisi deposu

ClickHouse `26.8.55.16`, Kafka'daki `traffic.raw`, `traffic.metrics` ve `signal.events`
topic'lerini ayrı bir aktarım servisi olmadan kendisi okur
(`infra/clickhouse/schema/01_schema.sql`):

```
Kafka topic → kafka_* tablosu (Kafka motoru) → mv_* (materialized view) → asıl tablo (MergeTree)
```

| Tablo | İçerik | Sıralama anahtarı |
|---|---|---|
| `traffic_raw` | Ham kavşak kayıtları | `(run_id, junction_id, sim_time)` |
| `traffic_metrics` | Spark'ın pencere göstergeleri, gelen her kopya | `(run_id, junction_id, window_start, ingested_at)` |
| `traffic_metrics_dedup` (görünüm) | Pencere başına tek satır, ilk gelen kopya; `processing_delay_ms`, `copies` | — |
| `signal_events` | Uygulanan plan değişiklikleri, `end_to_end_ms` | `(run_id, junction_id, sim_time)` |
| `kafka_rejected` | Üç topic'ten gelen bozuk ya da eksik mesajlar | `(topic, ingested_at)` |

- **Bozuk mesaj kaybolmaz:** Kafka motoru tabloları `kafka_handle_error_mode = 'stream'` ile
  kuruludur; ayrıştırılamayan mesaj tüketiciyi durdurmaz. Her topic için iki materialized view
  vardır: biri geçerli satırı asıl tabloya, tersi koşuldaki satırı `kafka_rejected`'a yazar. Böylece
  her mesaj tam bir kez bir tabloya düşer. Kafka tablolarındaki alanlar `Nullable`'dır; eksik alan
  `0`'a dönüşüp sessizce geçmez, `NULL` gelip doğrulamada yakalanır.
- **Tekrarlar:** Spark'ın "en az bir kez" yazması yüzünden aynı pencere iki kez gelebilir.
  `traffic_metrics` her kopyayı saklar (kaç tekrar olduğu görülebilsin); sorgular ve Grafana
  `traffic_metrics_dedup` görünümünü kullanır. Görünüm ilk kopyayı seçer, çünkü işleme gecikmesi ilk
  varışla ölçülür.
- **Gecikme ölçümü:** Her asıl tabloda `ingested_at` (satırın ClickHouse'a yazıldığı an, ms) vardır.
  - Aktarım gecikmesi: ham kaydın `ingested_at − produced_at`.
  - İşleme gecikmesi: `processing_delay_ms = ingested_at − min_produced_at`; pencere süresini de
    içerir.
  - Uçtan uca gecikme: koşucunun `signal.events`'e yazdığı `end_to_end_ms`; yalnızca adaptif
    koşularda, plan değiştiğinde oluşur.
- **Gecikmeyi düşük tutan ayar:** `kafka_flush_interval_ms` ham veri için `1000`, göstergeler ve
  olaylar için `500` ms. Varsayılan `7,5` sn, işleme gecikmesi ölçümünü şişiriyordu.
- **Kurulum ve enjeksiyon:** `clickhouse-init` servisi şemayı her açılışta çalıştırır (her komut
  `IF NOT EXISTS`). Şemadaki Kafka adresi ve topic adları `.env`'den gelir; metne yazılmadan önce
  yalnızca harf, rakam ve `. _ - :` karakterlerinden oluştuğu denetlenir. Analiz sorgularına koşu
  deseni parametreyle (`{runs:String}`) verilir, metin birleştirilmez.

## 5.5 Grafana: canlı izleme

Grafana `13.3.2` ve ClickHouse eklentisi `4.25.0` (`dashboards/traffic.json`). Dashboard dosyadan
yüklenir (provisioning); elle kurulum gerekmez. Panel 5 sn'de bir yenilenir; üstteki "Koşu"
listesinden koşu seçilir.

| Bölüm | Panel | Kaynak |
|---|---|---|
| Kavşakların anlık durumu | Kuyruk, bekleme (son pencere), akış | `traffic_metrics_dedup` |
| Seçili sinyal planı | Kavşak başına geçerli plan | `signal_events` |
| Kuyruk ve bekleme | Ortalama kuyruk ve bekleme, zamana göre | `traffic_metrics_dedup` |
| Kontrol değişiklikleri | Sinyal planı değişimleri (durum zaman çizelgesi) | `signal_events` |
| Gecikme | Gecikme özeti, uçtan uca ve işleme gecikmesi | `signal_events`, `traffic_metrics_dedup` |

- **En az yetki:** Grafana ClickHouse'a yalnızca okuma yetkisi olan `grafana_ro` kullanıcısıyla
  bağlanır (`infra/clickhouse/users.d/grafana_ro.xml`): `readonly = 2` (eklenti her sorguda
  `max_execution_time` gönderdiği için `readonly = 1` panelleri bozuyordu; ayarlar kısıtlarla
  sınırlı), sorgu başına varsayılan `30` sn ve en çok `100 000` satır, dakikada `600` sorgu. Tam yetkili ClickHouse şifresi Grafana konteynerine
  verilmez.
- **Koşu değişkeni:** "Koşu" listesi yalnızca `^[A-Za-z0-9_.:-]{1,64}$` kalıbına uyan koşuları
  gösterir; seçilen değer sorgulara Grafana'nın SQL kaçış biçimiyle (`${run_id:sqlstring}`) girer.
  Kullanıcı salt okunur olduğu için kaçış aşılsa bile veri değiştirilemez.
- **Dışarı veri yok:** Kullanım istatistiği gönderimi ve güncelleme kontrolü kapalı.

## 5.6 Sistem metrikleri ve sonuç analizi

- **Sistem metrikleri** (`analysis/system_metrics.sql`, ClickHouse'ta çalışır): koşu başına akış
  hızı (saniyede kayıt, beklenen kayda göre tamlık), süreklilik (`seq` boşlukları ve tekrarları,
  gelmeyen ya da eksik kayıtlı pencereler) ve gecikme (aktarım, işleme, uçtan uca; ortalama, p50,
  p95, en yüksek). Koşunun ilk ve son penceresi kısmidir (simülasyon saniyesi `1–1800`: ilk pencerede
  `59`, `[1800, 1860)` penceresinde `1` kayıt); bunlar kesinti sayılmaz, "kısmi pencere" diye ayrı
  sayılır.
- **Sonuç analizi** (`analysis/compare.py`, Docker'da): SUMO çıktılarından `simulation/traffic_metrics.py`
  ile üretilen trafik CSV'si ve ClickHouse'taki sistem metrikleri. Rapordaki grafikler 5.7'deki 18
  koşudan üretilmiştir; girdi `docs/report/figures/traffic_metrics_b18.csv`, çıktılar aynı klasörde.
  Aynı komut bu CSV'den aynı tabloları baytı baytına yeniden üretir. Senaryo × mod için üç
  tohumun ortalaması, adaptifin sabite göre yüzde değişimi, tablolar (CSV, Markdown) ve grafikler
  (PNG). SUMO'nun ortalamaları yalnızca yolculuğunu bitiren araçlardan hesaplandığı için betik ayrıca
  **aynı araçları** karşılaştırır: aynı tohumun iki modunda da yolculuğunu bitiren araçlar, koşuların
  `tripinfo.xml` dosyalarından kimlikle eşleştirilir (`trafik_ayni_araclar.csv`). Tek bağımlılık matplotlib `3.10.8`; bütün paketler sha256 hash'iyle sabit. ClickHouse'a
  `grafana_ro` ile bağlanır. Bozuk ya da tekrarlanan satırda satır numarasıyla durur; sessizce
  atlanan satır yoktur.

## 5.7 Ölçülen sistem başarımı (18 koşu)

Üç senaryo × iki mod × üç tohum = `18` koşu, bütün zincirden (koşucu → Kafka → Spark → ClickHouse
→ karar servisi → koşucu) geçirildi. Koşu kimlikleri `_b18` ekini taşır (`s1_fixed_1_b18` …);
her koşu `1800` simülasyon saniyesi, hız katsayısı `5` ile ~`361` gerçek saniye sürdü. Kaynak:
`docs/report/figures/sistem_*.csv`, `sistem_gecikme.png`.

| Ölçüm | Sabit (9 koşu) | Adaptif (9 koşu) |
|---|---|---|
| Akış hızı (kayıt/sn) | `14,95` | `14,96` |
| Aktarım gecikmesi p50 / p95 (ms) | `532` / `995` | `532` / `993` |
| İşleme gecikmesi, tam pencere, p50 / p95 (sn) | `15,1` / `16,2` | `15,0` / `16,0` |
| Plan değişimi | `0` | `13` |
| Uçtan uca gecikme p50 / p95 (sn) | oluşmaz | `14,4` / `14,6` |

- **Tamlık:** Her koşuda beklenen `5400` ham kaydın (`3` kavşak × `1800` sn) hepsi geldi; eksik ya da
  tekrarlanan `seq` `0`, kaydı olmayan simülasyon saniyesi `0`. Her koşuda `93` pencere (kavşak başına
  `31`); gelmeyen, iki kez gelen ya da içi eksik pencere `0`; reddedilen mesaj `0`. Akış hızı
  kuramsal değere (`3` kavşak × `5` = `15` kayıt/sn) eşittir; aradaki fark koşunun açılış süresidir.
- **Aktarım:** Ham kaydın üretilmesinden ClickHouse'a yazılmasına kadar en yüksek değer `1,58` sn.
  Bu değeri büyük ölçüde ClickHouse'un Kafka'dan toplu okuma süresi (`1000` ms) belirler.
- **İşleme gecikmesi neden ~15 sn:** Bir pencere ancak bittiğinde ve gecikme payı geçtiğinde
  yazılabilir: `60 + 5 = 65` simülasyon saniyesi, hız katsayısı `5` ile `13` gerçek saniye. Buna
  Spark tetik aralığı (en çok `2` sn) ve ClickHouse'un toplu okuması (`500` ms) eklenir. Yani
  gecikmenin çoğu pencere tasarımından gelir; Spark'ın hesap süresi küçüktür. İstisna koşunun
  sonudur: `[1740, 1800)` penceresi tam (`60` kayıt) olduğu hâlde onu kapatacak `1805`. saniyeden
  sonraki kayıt hiç gelmez; pencere koşu sonu süre aşımıyla (`30` sn) kapanır ve işleme gecikmesi
  `45–47` sn olur. Tek kayıtlı `[1800, 1860)` penceresi de aynı yolla `33–35` sn'de çıkar. Bu iki
  pencere dışında 18 koşudaki en yüksek işleme gecikmesi `16,5` sn'dir. Tablodaki tam pencere p95'i
  süre aşımıyla kapanan pencereyi de içerir; bu, tam pencerelerin ~%3'ü (`29`'da `1`) olduğu için
  yüzde 95'lik dilimi değiştirmez.
- **Uçtan uca:** Kararın dayandığı penceredeki ilk kaydın üretilmesinden planın simülasyonda
  uygulanmasına kadar. İşleme gecikmesinden biraz kısadır: karar servisi göstergeyi doğrudan
  Kafka'dan okur, işleme gecikmesi ise ClickHouse'un toplu okumasını da içerir. Planın uygulandığı
  simülasyon anı bu gecikme kadar (~`72` simülasyon saniyesi) pencerenin başından sonradır:
  `[720, 780)` penceresine dayanan komutlar `791–793`., `[840, 900)` penceresine dayananlar
  `910–913`. saniyede uygulandı.

Deney sonuçları ve tartışma ayrı bir bölümde, bu araçların ürettiği tablo ve grafiklerle verilir.
