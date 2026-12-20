# YazLab1-Proje2

Kocaeli Üniversitesi YazLab1 Dersi İkinci Projesi: Büyük Veri Uygulamaları • Gerçek Zamanlı Trafik Projesi

Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi. Gerçek bir yol ağındaki
en az üç bağlantılı sinyalize kavşak SUMO ile simüle edilir. Kavşak verisi TraCI ile okunup Kafka'ya
aktarılır, Spark Structured Streaming ile pencere tabanlı işlenir, ClickHouse'ta saklanır ve Grafana'da
izlenir. Ayrı bir karar servisi eşik kurallarına göre sinyal planını seçer. Sabit zamanlı ve eşik tabanlı
adaptif kontrol aynı senaryolarda karşılaştırılır.

## Mimari

```mermaid
flowchart LR
    subgraph SIM["Simülasyon"]
        SUMO["SUMO 1.29<br/>Pendik, K1, K2, K3"]
        RUN["runner<br/>(TraCI)"]
        SUMO <-->|TraCI| RUN
    end

    subgraph K["Kafka (KRaft)"]
        RAW[["traffic.raw"]]
        MET[["traffic.metrics"]]
        CMD[["signal.commands"]]
        EVT[["signal.events"]]
    end

    SPARK["Spark Structured Streaming<br/>1 dk pencere, kavşak başına"]
    DEC["decision<br/>eşik tabanlı karar servisi"]
    CH[("ClickHouse<br/>traffic_raw, traffic_metrics,<br/>signal_events, kafka_rejected")]
    GRA["Grafana<br/>salt okunur grafana_ro"]
    ANA["analysis<br/>compare.py"]
    FIG["Tablolar ve grafikler<br/>docs/report/figures"]

    RUN -->|kavşak telemetrisi| RAW
    RAW --> SPARK
    SPARK --> MET
    MET --> DEC
    DEC -->|plan kararı| CMD
    CMD --> RUN
    RUN -->|uygulanan plan| EVT

    RAW --> CH
    MET --> CH
    EVT --> CH
    CH --> GRA
    CH --> ANA
    RUN -.->|tripinfo, summary<br/>traffic_metrics.csv| ANA
    ANA --> FIG
```

- Servisler birbirini doğrudan çağırmaz; yalnızca dört Kafka topic'i üzerinden konuşur. Mesaj biçimi
  [docs/sozlesme.md](docs/sozlesme.md)'dedir.
- ClickHouse topic'leri kendi Kafka motoruyla okur; sözleşmeye uymayan mesajlar `kafka_rejected`
  tablosuna yazılır, sessizce atılmaz. Spark aynı doğrulamayı kendi girişinde yapar.
- Sabit modda karar servisi plan göndermez (`config/thresholds.yaml` > `enabled_modes`); koşucu
  `signal.commands`'ı yalnızca adaptif modda dinler.
- Grafana ve analiz ClickHouse'a yalnızca okuma yetkisi olan `grafana_ro` kullanıcısıyla bağlanır.

## Kullanılan teknolojiler ve kütüphaneler

Bütün imajlar ve paketler tam sürüme sabittir (`latest` yok); pip paketleri sha256 hash'iyle kurulur
(`--require-hashes`).

| Bileşen | Sürüm | Nerede, ne için |
|---|---|---|
| Docker Compose | Docker Desktop (WSL 2) | Bütün servisler tek `docker-compose.yml`'de |
| Apache Kafka | 4.3.2 (`apache/kafka`, KRaft, tek düğüm) | Mesaj kuyruğu, 4 topic |
| Apache Spark | 4.3.0, Scala 2.13, Java 17, Python 3.10 | Pencere hesabı (`streaming/`) |
| spark-sql-kafka-0-10 | 4.3.0 | Spark'ın Kafka bağlayıcısı |
| pandas, numpy, pyarrow | 2.3.3, 2.2.6, 25.0.1 | Spark imajında, `streaming/requirements.txt` |
| ClickHouse | 26.8.55.16 | Zaman serisi deposu (`infra/clickhouse/`) |
| Grafana | 13.3.2 | Dashboard (`dashboards/`) |
| grafana-clickhouse-datasource | 4.25.0 | Grafana'nın ClickHouse eklentisi |
| Python | 3.12 (`python:3.12-slim`, digest'e sabit) | runner, decision ve analysis imajları |
| SUMO (eclipse-sumo, traci, sumolib) | 1.29.0 | Trafik simülasyonu (`simulation/`) |
| confluent-kafka | 2.16.2 | runner ve decision'ın Kafka istemcisi |
| PyYAML | 6.0.4 | Ayar dosyaları (`config/`) |
| matplotlib | 3.10.8 (numpy 2.4.2, pillow 12.1.1 vb.) | Sonuç grafikleri (`analysis/requirements.txt`) |
| OpenStreetMap | © OpenStreetMap katkıcıları, ODbL | Yol ağı (`simulation/pendik_osm/`) |

## Klasör yapısı

| Klasör | İçerik |
|---|---|
| `simulation/` | SUMO ağı, senaryolar, TraCI koşucusu ve üreticisi |
| `decision/` | Eşik tabanlı karar servisi |
| `streaming/` | Spark Structured Streaming işi |
| `infra/` | Servis ayarları (ClickHouse şeması vb.) |
| `dashboards/` | Grafana dashboard ve provisioning dosyaları |
| `analysis/` | Sistem metrikleri sorguları ve sonuç analizi |
| `config/` | Ağ, simülasyon ve eşik ayar dosyaları |
| `scripts/` | Senaryo rotalarını üreten ve ölçen betikler |
| `docs/` | Veri sözleşmesi, rapor bölümleri ve grafikleri (`docs/report/`), örnek veri |
| `results/` | Koşu çıktıları ve analiz sonuçları (git dışı, koşu sırasında oluşur) |

## Kurulum

Gereksinimler: Docker Desktop (WSL 2) ve Git.

```powershell
git clone https://github.com/Xatuhan/YazLab1-Proje2.git
cd YazLab1-Proje2
Copy-Item .env.example .env
```

`.env` repoya girmez. İçindeki örnek şifreleri (`CLICKHOUSE_PASSWORD`, `CLICKHOUSE_GRAFANA_PASSWORD`,
`GRAFANA_ADMIN_PASSWORD`) değiştirin; üçü birbirinden farklı olsun.
Kafka adresi, topic adları, portlar ve şifreler yalnızca bu dosyadan okunur; topic adları
[docs/sozlesme.md](docs/sozlesme.md) ile aynı olmalıdır.

## Çalıştırma

```powershell
docker compose up -d      # tüm servisleri başlatır
docker compose ps         # durum
docker compose stop       # durdurur (veriler korunur)
```

| Servis | Görev | Bilgisayardan erişim |
|---|---|---|
| `kafka` | Tek düğümlü Kafka (KRaft) | `localhost:9094` (konteynerler arası `kafka:9092`) |
| `kafka-init` | 4 topic'i `.env`'deki adlarla oluşturur, sonra kapanır | — |
| `clickhouse` | Zaman serisi deposu; Kafka'daki `traffic.raw`, `traffic.metrics` ve `signal.events`'i kendisi okur | `http://localhost:8123` |
| `clickhouse-init` | Tabloları `infra/clickhouse/schema/*.sql`'den kurar, sonra kapanır | — |
| `grafana` | Dashboard | `http://localhost:3000` (kullanıcı ve şifre `.env`'de) |
| `spark` | Structured Streaming işi (`streaming/stream.py`); imaj ilk açılışta `streaming/Dockerfile`'dan derlenir | — |
| `decision` | Eşik tabanlı karar servisi (`decision/service.py`): `traffic.metrics`'i okur, adaptif koşulara plan kararı yazar | — |
| `runner` | SUMO koşucusu (`simulation/`); "deney" profilinde, yalnızca `docker compose run` ile başlar (bkz. Deneyler) | — |
| `analysis` | Sonuç analizi (`analysis/compare.py`); "analiz" profilinde, yalnızca `docker compose run` ile başlar | — |

Tüm portlar yalnızca `127.0.0.1`'e açılır; ağdaki başka bilgisayarlar erişemez. Her servisin
bellek ve işlemci sınırı `docker-compose.yml` içindedir.

### Kafka'yı konsoldan denemek

Bir pencerede tüketici:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic traffic.raw --from-beginning
```

Diğer pencerede üretici (her satır bir mesaj; çıkış Ctrl+C):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic traffic.raw
```

Örnek veri dosyasını tek seferde göndermek ve Spark'ın okuduğunu görmek (18 satır):

```powershell
cmd /c "docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic traffic.raw < docs\ornek_raw.jsonl"
docker compose logs spark --tail 40
```

Dosya `cmd` yönlendirmesiyle bayt bayt gönderilir. `Get-Content ... |` kullanmayın: Windows PowerShell 5.1
ilk satırın başına görünmez bir BOM (`EF BB BF`) ekler, o satır geçersiz JSON olur ve Spark onu atar.

Topic listesi:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

### Pencere göstergeleri

Spark, `traffic.raw`'daki kayıtları koşu ve kavşak başına simülasyon saatine (`sim_time`) göre
pencerelere ayırır. Her pencere için ortalama kuyruk, bekleme, hız ve doluluk ile kayıt sayısını ve
en erken `produced_at` değerini hesaplar. Ayarlar `.env`'dedir:

| Ayar | Anlamı |
|---|---|
| `METRICS_WINDOW_SECONDS` | Pencere süresi, simülasyon saniyesi |
| `METRICS_LATENESS_SECONDS` | Geç kayıt payı: kavşağın en yeni kaydı pencere sonunu bu kadar geçince pencere yazılır |
| `METRICS_IDLE_TIMEOUT_SECONDS` | Koşu sonu: bu kadar gerçek saniye kayıt gelmezse açık pencereler yazılır |
| `METRICS_TRIGGER_SECONDS` | Spark'ın yeni veriyi ve koşu sonunu kontrol aralığı |

Her pencere tam bir kez yazılır. Koşular arka arkaya çalışsa da (`sim_time` her koşuda 0'dan başlar)
birbirini etkilemez. Kapanmış bir pencereye sonradan gelen kayıt atılır. Neden Spark'ın hazır
`window()` + `withWatermark()` ikilisinin kullanılmadığı `streaming/windowing.py` başında yazılıdır.

Sonuçlar `traffic.metrics` topic'ine pencere başına bir JSON mesajı olarak yazılır; mesaj anahtarı
`junction_id`'dir. Bir pencere, kavşağın en yeni kaydı pencere sonunu gecikme payı kadar geçince yazılır
(varsayılanlarla 60 + 5 simülasyon saniyesi, üstüne en çok bir tetik aralığı). İzlemek için:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic traffic.metrics --from-beginning --formatter-property print.key=true
```

Spark okuduğu yeri ve açık pencereleri `spark-checkpoint` volume'unda saklar. Yeniden başlatılınca
kaldığı yerden devam eder; pencereler kaybolmaz ve iki kez yazılmaz. Kafka verisi de `kafka-data`
volume'unda kalıcıdır. İkisi birlikte tutulur: biri silinip öbürü kalırsa Spark'ın sakladığı konum
Kafka'daki veriyle uyuşmaz.

Boştayken maliyet: koşu sonunu yakalamak için Spark veri yokken de her `METRICS_TRIGGER_SECONDS`'ta
boş bir parti çalıştırır (2 sn'de ~%30 tek çekirdek). Çalışmadığınız zamanlarda `docker compose stop`
kullanın.

### ClickHouse

ClickHouse üç topic'i Kafka'dan kendisi okur ve tablolara yazar. Tablolar `docker compose up`'ta
`clickhouse-init` tarafından kurulur. Kafka broker ve topic adları SQL'e elle yazılmaz; `.env`'den
gelir, yani topic adı değişirse yalnızca `.env` düzenlenir.

| Tablo | İçerik |
|---|---|
| `traffic_raw` | Ham kayıtlar (`traffic.raw`) |
| `traffic_metrics` | Spark'ın pencere göstergeleri (`traffic.metrics`), gelen her kopyayla |
| `traffic_metrics_dedup` | Tekrarsız pencereler: pencere başına tek satır. Sorgular ve Grafana bunu kullanır |
| `signal_events` | Uygulanan sinyal planları (`signal.events`) |
| `kafka_rejected` | Bozuk JSON ya da gerekli alanı eksik mesajlar, hata nedeniyle |

Her tabloda `ingested_at`, satırın ClickHouse'a yazıldığı andır (UTC). `traffic_metrics_dedup`'taki
`processing_delay_ms` işleme gecikmesidir: pencerenin ClickHouse'a ilk varışı − `min_produced_at`.

Spark, Kafka'ya "en az bir kez" yazar: çökme sonrası aynı pencere iki kez gelebilir.
`traffic_metrics_dedup` ilk geleni alır; `copies` sütunu 1'den büyükse o pencere tekrar gelmiştir.

Sorgu denemek için (kullanıcı ve şifre `.env`'den okunur):

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --query "SELECT run_id, junction_id, window_start, avg_queue, processing_delay_ms, copies FROM traffic_metrics_dedup ORDER BY run_id, junction_id, window_start"
docker compose exec clickhouse clickhouse-client --database traffic --query "SELECT topic, error, raw_message FROM kafka_rejected"
```

**Bir koşuyu yeniden çalıştırmadan önce** o koşunun satırlarını silin. `run_id` aynı kalırsa
(`senaryo_mod_tohum`) yeni koşunun pencereleri eskileriyle karışır ve `traffic_metrics_dedup` eski
değerleri gösterir. Örnek, `s2_adaptive_1` için:

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --param_run=s2_adaptive_1 --multiquery --query "DELETE FROM traffic_raw WHERE run_id = {run:String}; DELETE FROM traffic_metrics WHERE run_id = {run:String}; DELETE FROM signal_events WHERE run_id = {run:String};"
```

**Şemayı değiştirmek:** `clickhouse-init` yalnızca olmayan tabloyu kurar (`IF NOT EXISTS`); var olan
bir tablo ya da view SQL dosyası değişince kendiliğinden güncellenmez. Değişen nesneyi silin
(`DROP VIEW mv_traffic_raw` gibi) ve `docker compose up clickhouse-init` çalıştırın. Asıl tabloyu
silmek içindeki veriyi de siler.

### Grafana

`http://localhost:3000` adresinde `.env`'deki `GRAFANA_ADMIN_USER` ve `GRAFANA_ADMIN_PASSWORD` ile giriş
yapın. **Dashboards > Adaptif trafik sinyali** açılışta `dashboards/traffic.json`'dan kendiliğinden
yüklenir; veri kaynağı `dashboards/provisioning/` dosyalarından kurulur, elle ayar gerekmez.

| Bölüm | İçerik |
|---|---|
| Kavşakların anlık durumu | Her kavşağın son penceredeki kuyruğu (renkli) ve beklemesi; son pencere ve son veriden bu yana geçen süre |
| Seçili sinyal planı | Her kavşağın `signal_events`'teki son planı, uygulandığı an ve uçtan uca gecikmesi |
| Kuyruk ve bekleme | Kavşak başına bir çizgi, her nokta bir pencere |
| Kontrol değişiklikleri | Kavşak başına bir şerit; plan her değiştiğinde renk değişir. Renkler koşudaki ilk görülme sırasına göre verilir (başlangıç planı yeşil, sonrakiler turuncu, mor, mavi …), plan adları ayar gerektirmez |
| Gecikme | Uçtan uca gecikme (plan uygulandığı an − kararı tetikleyen ilk ölçümün üretildiği an; yalnızca adaptif modda) ve işleme gecikmesi (pencerenin ClickHouse'a varışı − penceredeki ilk ölçümün üretildiği an; iki modda da). Özet kutusu ve kavşak başına grafikler |

- Üstteki **Koşu** listesinden koşu seçilir; en yeni koşu en üsttedir. Panel 5 sn'de bir yenilenir.
- Zaman eksenindeki saat, pencerenin ilk kaydının üretildiği gerçek saattir. Eski bir koşuya bakarken
  sağ üstteki zaman aralığını o koşunun saatine göre genişletin.
- Kuyruk renk eşikleri (5 ve 10 araç) **geçicidir**; eşik dosyası hazır olunca onunla aynı yapılacak.
- Grafana, ClickHouse'a salt okunur `grafana_ro` kullanıcısıyla bağlanır
  (`infra/clickhouse/users.d/grafana_ro.xml`, şifre `.env`'de `CLICKHOUSE_GRAFANA_PASSWORD`). Bu
  kullanıcı yalnızca `.env`'deki veritabanını okuyabilir. Yazamaz, silemez, Kafka tablolarından mesaj
  çekemez, sorgu günlüklerini ve kullanıcı listesini göremez (`system.tables` gibi tablolarda yalnızca
  okuyabildiği tabloları görür). Sorgu başına en çok 60 sn ve 512 MB kullanabilir.
- Dashboard dosyadan geldiği için arayüzden kaydedilemez. Değişikliği **Share > Export > Save to file**
  ile dışa aktarıp `dashboards/traffic.json` yerine koyun, sonra `docker compose restart grafana`.
  Grafana dosyadaki değişikliği kendiliğinden görmez (Windows'ta klasör bağlamasından değişiklik
  bildirimi gelmiyor); yeniden başlatma şart. Dashboard `grafana-data` volume'unda değil dosyada
  durduğu için konteyner silinip yeniden kurulsa da geri gelir.

### Akışı sıfırlamak

Kafka'daki mesajları ve Spark'ın konumunu birlikte siler; ClickHouse ve Grafana verisine dokunmaz.
ClickHouse'un Kafka'da okuduğu yer de silinir; yeni mesajları baştan okur, eski satırları ise tutar.

```powershell
docker compose rm -sf kafka kafka-init spark
docker volume rm yazlab-trafik_kafka-data yazlab-trafik_spark-checkpoint
docker compose up -d
```

ClickHouse'u da boşaltmak için ilk satıra `clickhouse`, ikinci satıra `yazlab-trafik_clickhouse-data`
ekleyin; tablolar `up`'ta yeniden kurulur.

## Testler

Pencere hesabının testleri Spark konteynerinde çalışır (yaklaşık 1 dakika):

```powershell
docker compose run --rm --no-deps -v "${PWD}/docs:/opt/docs:ro" spark /opt/spark/bin/spark-submit --master "local[2]" --py-files /opt/app/windowing.py,/opt/app/stream.py /opt/app/tests/test_windowing.py
```

Testler örnek dosyanın (`docs/ornek_raw.jsonl`) pencerelerini elle hesaplanmış değerlerle karşılaştırır.
Ayrıca şunları denetler: art arda iki koşu, geç kayıt, bozuk kayıt, koşu sonunda son pencerenin
yazılması, hiçbir pencerenin iki kez yazılmaması ve `traffic.metrics` mesajının sözleşmedeki alan, sıra
ve tiplere uyması.

## Deneyler (`simulation/experiments.py`)

3 senaryo (`S1`, `S2`, `S3`) × 2 mod (`fixed`, `adaptive`) × 3 tohum (`1`, `2`, `3`) = 18 koşuyu
[config/simulation.yaml](config/simulation.yaml) ayarlarıyla sırayla çalıştırır ve çıktıları
`results/<run_id>/` (`tripinfo.xml`, `summary.xml`, `stats.xml`) altına yazar.

### Docker Compose ile çalıştırma (`runner` servisi içinde)

1. Altyapı ve karar servisini başlatın:
   ```powershell
   docker compose up -d kafka kafka-init clickhouse clickhouse-init grafana spark decision
   ```
2. Önce tek senaryoyu (6 koşu) deneyin:
   ```powershell
   docker compose run --rm runner python -u simulation/experiments.py --scenarios S1
   ```
3. Tüm 18 koşuyu çalıştırın (bilgisayarın uyku moduna geçmediğinden emin olun):
   ```powershell
   docker compose run --rm runner python -u simulation/experiments.py
   ```
   Yarım kalan bir seriyi kaldığı yerden sürdürmek için `--skip-existing` eklenebilir.

Tek bir koşu (örnek: S2, tohum 1, adaptif; hız katsayısı 5 ile ~6 dakika):

```powershell
docker compose run --rm runner python -u simulation/runner.py --scenario S2 --seed 1 --mode adaptive
```

Koşunun kimliği `s2_adaptive_1` olur; Grafana'da üstteki "Koşu" listesinden seçilir. `runner`
"deney" profilindedir: `docker compose up -d` onu başlatmaz, yalnızca `docker compose run` başlatır.

Aynı kimlikle ikinci kez koşmak ClickHouse'ta eski ve yeni satırları karıştırır. Koşuyu tekrarlarken
kimliğe bir etiket ekleyin (harf, rakam ve `_ . : -`); aşağıdaki koşunun kimliği `s2_adaptive_1_b2` olur:

```powershell
docker compose run --rm -e SIM_RUN_TAG=b2 runner python -u simulation/runner.py --scenario S2 --seed 1 --mode adaptive
```

S1 ve S2 koşularının kullandığı rota dosyaları repodadır (`simulation/demand/s1_seed*.rou.xml`,
`scripts/generate_s1.py` üretir); koşudan önce ayrıca bir şey üretmek gerekmez.

### Sistem metrikleri (`analysis/system_metrics.sql`)

Koşular bittikten sonra ClickHouse'taki verilerden akış hızını, sürekliliği ve gecikmeyi hesaplar.
Hangi koşuların hesaplanacağı `--param_runs` ile düzenli ifade olarak verilir; aşağıdaki 18 deney
koşusunu seçer (`'^s2_'` yalnız S2'yi):

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --queries-file /analysis/system_metrics.sql --param_runs='^s[123]_(fixed|adaptive)_[0-9]+' --format PrettyCompactMonoBlock
```

| Tablo | Ne gösterir |
|---|---|
| 1. Akış hızı | Koşu başına ham kayıt, saniyede kayıt, beklenen kayda göre tamlık (%) |
| 2. Süreklilik, ham | `seq` boşlukları ve tekrarları, kavşak başına kaydı olmayan simülasyon saniyeleri |
| 3. Süreklilik, pencere | Gelmeyen, iki kez gelen ve eksik kayıtlı pencereler; dakikada pencere |
| 4. Gecikme, koşu başına | Ham kaydın ClickHouse'a aktarımı, işleme ve uçtan uca gecikme (ms): ortalama, p50, p95, en yüksek |
| 5. Mod başına | Sabit ve adaptif modun akış hızı ve gecikmesi, bütün ölçümler üzerinden |
| 6. Reddedilen mesajlar | `kafka_rejected`'daki bozuk mesajlar, topic başına |

Okurken bilinmesi gerekenler:

- Koşunun ilk ve son penceresi kısmidir (simülasyon saniyesi 1–1800: ilk pencerede 59, `[1800,1860)`
  penceresinde 1 kayıt). Bunlar "kısmi pencere" diye ayrı sayılır; kesinti, "iç eksik pencere"dir.
- İşleme gecikmesi pencere süresini de içerir: 60 simülasyon saniyesi, hız katsayısı 5 ile ~12 gerçek
  saniye. Koşunun son iki penceresi yeni kayıt gelmediği için 30 sn süre aşımıyla yazılır; en yüksek
  değeri bunlar belirler, p50/p95 koşu ortasındaki gecikmeyi gösterir.
- Uçtan uca gecikme yalnızca adaptif koşularda, plan değiştiğinde oluşur.

### Sonuç analizi (`analysis/compare.py`)

Sabit ve adaptif kontrolü karşılaştıran tabloları ve grafikleri üretir:

- **Trafik:** koşu başına SUMO sonuçlarından (`simulation/traffic_metrics.py` çıktısı) senaryo × mod
  için tohumların ortalaması ve adaptifin sabite göre yüzde değişimi. Bekleme, yolculuk süresi, kuyruk
  ve duruşta azalış; geçen araç ve hızda artış iyileşmedir.
- **Aynı araçlar:** trafik ortalamaları yalnızca yolculuğunu bitiren araçlardandır; adaptif mod daha
  çok aracı bitirince ortalama yanıltabilir. Bu yüzden aynı tohumun iki modunda da yolculuğunu bitiren
  araçlar, koşuların `tripinfo.xml` dosyalarından kimlikle eşleştirilip ayrıca karşılaştırılır.
- **Sistem:** yukarıdaki sistem metrikleri sorguları, ClickHouse'tan.

Docker içinde çalışır; bilgisayara Python paketi kurulmaz. Tek bağımlılık matplotlib; sürümler ve
sha256 hash'leri `analysis/requirements.txt`'te sabit. ClickHouse'a salt okunur `grafana_ro`
kullanıcısıyla bağlanır. İlk çalıştırmada imaj derlenir (~400 MB).

Rapordaki tablo ve grafikler (`docs/report/figures/`) 18 `_b18` koşusundan şu komutla üretildi:

```powershell
docker compose run --rm analysis --trafik docs/report/figures/traffic_metrics_b18.csv --cikti docs/report/figures --kosular '_b18$'
```

Sistem metrikleri için koşuların ClickHouse'ta, aynı araçlar için `results/<run_id>/tripinfo.xml`'de
olması gerekir. Yalnız trafik tabloları (ClickHouse ve `results/` olmadan):

```powershell
docker compose run --rm analysis --trafik docs/report/figures/traffic_metrics_b18.csv --kosular '_b18$' --sistem-yok --ayni-arac-yok
```

| Seçenek | Ne yapar |
|---|---|
| `--trafik <dosya>` | Trafik CSV'si (varsayılan `analysis/data/traffic_metrics.csv`, A'nın koşuları) |
| `--cikti <klasör>` | Çıktı klasörü (varsayılan `results/analiz`, git dışı) |
| `--kosular '<desen>'` | Hangi koşular, düzenli ifade (varsayılan 18 deney koşusu; `'^s2_'` yalnız S2) |
| `--sistem-yok` | ClickHouse'a bağlanmaz, yalnız trafik tabloları |
| `--tripinfo <klasör>` | Koşu klasörlerinin yeri, aynı araçlar için (varsayılan `results`) |
| `--ayni-arac-yok` | Aynı araçlar karşılaştırmasını yapmaz |

Çıktılar: `sonuclar.md` (bütün tablolar), `trafik_karsilastirma.csv`, `trafik_ayni_araclar.csv` (ve
tohum başına `trafik_ayni_araclar_tohum.csv`), `sistem_*.csv`, gösterge başına `trafik_*.png` (senaryo
başına sabit/adaptif çubukları, noktalar tek tek tohumlar) ve `sistem_gecikme.png`. Bir tohumun
`tripinfo.xml`'i yoksa o tohum adıyla uyarı verilerek atlanır; bozuk XML ya da değerde betik durur.
Trafik CSV'sindeki ve ClickHouse'taki koşular aynı değilse betik uyarır: sistem metrikleri yalnızca
Kafka'dan geçen koşular için vardır. Bozuk ya da tekrarlanan satırda satır numarasıyla durur.

### Yerel `.venv` ile çevrimdışı deneme

```powershell
.\.venv\Scripts\python.exe simulation\experiments.py --scenarios S1 --speed-factor 0 --no-kafka
```

## Sık karşılaşılan sorunlar

**`.env eksik` hatası:** `.env` dosyası yok. `Copy-Item .env.example .env` çalıştırın.

**Grafana açılmıyor ya da Spark paket indiremiyor, günlükte `x509: certificate signed by unknown authority`
veya `PKIX path building failed`, Spark imajı derlenirken pip `CERTIFICATE_VERIFY_FAILED`:** HTTPS trafiğini araya girerek inceleyen bir antivirüs (ör. Norton
Web Shield) kendi kök sertifikasını kullanıyor; konteynerler bu sertifikayı tanımıyor. TLS doğrulamasını
kapatmayın. Bunun yerine antivirüsün kök sertifikasını yalnızca bu bilgisayarda konteynerlere tanıtın:

1. Kök sertifikayı Windows'tan PEM olarak dışa aktarın: `certs/antivirus-root.crt`
   (`certmgr.msc` > Güvenilen Kök Sertifika Yetkilileri > sertifika > Tüm Görevler > Dışarı Aktar >
   "Base-64 kodlanmış X.509").
2. Spark (Java) için sertifika deposu oluşturun:

   ```powershell
   docker run --rm --entrypoint sh -v "${PWD}/certs:/certs" apache/spark:4.3.0-scala2.13-java17-python3-ubuntu -c 'cp $JAVA_HOME/lib/security/cacerts /certs/truststore.jks && keytool -importcert -noprompt -alias antivirus-root -file /certs/antivirus-root.crt -keystore /certs/truststore.jks -storepass changeit'
   ```

3. Repo kökünde `docker-compose.override.yml` oluşturun (Compose bunu kendiliğinden birleştirir):

   ```yaml
   services:
     grafana:
       environment:
         SSL_CERT_DIR: /etc/ssl/certs:/etc/ssl/extra-certs
       volumes:
         - ./certs:/etc/ssl/extra-certs:ro
     spark:
       build:
         secrets:
           - extra_ca
       environment:
         JAVA_TOOL_OPTIONS: -Djavax.net.ssl.trustStore=/etc/ssl/extra-certs/truststore.jks -Djavax.net.ssl.trustStorePassword=changeit
       volumes:
         - ./certs:/etc/ssl/extra-certs:ro
   secrets:
     extra_ca:
       file: ./certs/antivirus-root.crt
   ```

   `extra_ca`, Spark imajı derlenirken pip'in paket indirmesi içindir (`streaming/Dockerfile`).
   Sertifika yalnızca derleme anında kullanılır, imaja yazılmaz. İmaj daha önce sertifikasız
   derlenmeye çalışıldıysa `docker compose build spark` ile yeniden derleyin.

`certs/` ve `docker-compose.override.yml` `.gitignore`'dadır; repoya girmez, başka bilgisayarı etkilemez.
`changeit`, Java sertifika deposunun herkesçe bilinen varsayılan şifresidir; depoda yalnızca açık
sertifikalar bulunur.
