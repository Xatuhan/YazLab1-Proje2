# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

YazLab I dersi, 2. proje: Büyük Veri Uygulamaları • Gerçek Zamanlı Trafik Projesi.

İstanbul Pendik'te Sahil Bulvarı üzerindeki üç ardışık sinyalize kavşak SUMO ile simüle edilir.
Kavşaklardan her simülasyon saniyesinde ölçülen kuyruk, bekleme, hız ve doluluk değerleri Kafka'ya
akar. Spark bu akışı 60 saniyelik pencerelerde özetler. Ayrı bir karar servisi bu özetlere eşik
kurallarını uygular; yoğunluk kalıcı hâle gelince kavşağın sinyal planını değiştirir ve komut
simülasyona geri döner. Bütün veri ClickHouse'ta saklanır ve Grafana'da canlı izlenir. Sistem, sabit
zamanlı kontrol ile eşik tabanlı adaptif kontrolü aynı trafik talebi altında karşılaştırır.

Makine öğrenmesi kullanılmaz; karar yalnızca ölçülebilir göstergeler ve açık eşik kurallarıyla
verilir. Bütün servisler tek bir `docker compose up -d` komutuyla açılır.

![Grafana dashboard'u, S2 adaptif koşusu](docs/images/grafana-genel.png)

*S2 adaptif koşusunun 1020. simülasyon saniyesi: ana yoldaki yoğunluk algılanmış, üç kavşak da
`anayol` planına geçmiş.*

## İçindekiler

- [Öne çıkan sonuçlar](#öne-çıkan-sonuçlar)
- [Konum ve yol ağı](#konum-ve-yol-ağı)
- [Senaryolar](#senaryolar)
- [Mimari](#mimari)
- [Eşik mantığı ve sinyal planları](#eşik-mantığı-ve-sinyal-planları)
- [Kullanılan teknolojiler](#kullanılan-teknolojiler)
- [Klasör yapısı](#klasör-yapısı)
- [Kurulum ve çalıştırma](#kurulum-ve-çalıştırma)
- [Deneyleri çalıştırma](#deneyleri-çalıştırma)
- [Grafana ile izleme](#grafana-ile-izleme)
- [Sonuç analizi](#sonuç-analizi)
- [Testler](#testler)
- [Ayarlar](#ayarlar)
- [Veri hattının ayrıntıları](#veri-hattının-ayrıntıları)
- [Güvenlik](#güvenlik)
- [Sık karşılaşılan sorunlar](#sık-karşılaşılan-sorunlar)
- [Rapor ve belgeler](#rapor-ve-belgeler)
- [Atıflar](#atıflar)

## Öne çıkan sonuçlar

3 senaryo × 2 kontrol modu × 3 rastgele tohum = 18 koşu. Değerler üç tohumun ortalamasıdır;
yüzde, adaptif modun sabit moda göre değişimidir.

| Senaryo | Gösterge | Sabit | Adaptif | Değişim |
|---|---|---:|---:|---:|
| S1 (normal) | Bütün göstergeler | | | %0,0 (plan hiç değişmedi) |
| S2 (ana yol yoğun) | Ortalama bekleme (sn) | 103,41 | 76,74 | −%25,8 |
| S2 | Ortalama kuyruk (araç) | 22,28 | 18,22 | −%18,2 |
| S2 | Geçen araç (araç/sa) | 553,3 | 689,3 | +%24,6 |
| S2 | Ortalama yolculuk (sn) | 300,31 | 300,00 | −%0,1 |
| S2 | Ortalama hız (m/sn) | 7,44 | 6,90 | −%7,3 |
| S3 (yan yol yoğun) | Ortalama bekleme (sn) | 85,97 | 64,15 | −%25,4 |
| S3 | Ortalama kuyruk (araç) | 15,84 | 12,61 | −%20,4 |
| S3 | Ortalama yolculuk (sn) | 178,40 | 156,83 | −%12,1 |

- **S1'de** adaptif kontrol hiç devreye girmez. Bu, kuralın amacına uygundur: normal trafikteki tek
  pencerelik kısa yoğunlaşmalar plan değiştirmez.
- **S2'de** bekleme, kuyruk ve geçen araç üç tohumun hepsinde adaptif modda daha iyidir; tohumların
  aralıkları örtüşmez. Yolculuk süresi değişmemiş, hız düşmüş görünür, çünkü bu ortalamalara yalnızca
  yolculuğunu bitiren araçlar girer ve adaptif modda çok daha fazla araç bitirir. İki modda da bitiren
  aynı araçlarda yolculuk 300,5 sn'den 224,2 sn'ye iner (−%25,4).
- **S3'te** iyileşme iki tohumdan gelir; üçüncü tohumda plan ancak koşunun sonuna doğru değiştiği
  için etki yoktur. Ayrıntı ve tartışma: [docs/report/06-sonuclar-ve-tartisma.md](docs/report/06-sonuclar-ve-tartisma.md).

Sistem tarafında (18 koşu, [docs/report/05-veri-hatti-ve-izleme.md](docs/report/05-veri-hatti-ve-izleme.md) bölüm 5.7):

| Ölçüm | Değer |
|---|---|
| Akış hızı | ~15 kayıt/sn (3 kavşak × hız katsayısı 5) |
| Kayıp ya da tekrarlanan kayıt | 0 (her koşuda beklenen 5400 kaydın hepsi geldi) |
| İşleme gecikmesi, p50 | ~15 sn (çoğu 60 sn'lik pencerenin dolmasını beklemekten gelir) |
| Uçtan uca gecikme, p50 (ölçümden planın uygulanmasına) | ~14,4 sn |
| Plan değişimi | sabit modda 0, adaptif modda 13 |

![Ortalama bekleme süresi, sabit ve adaptif](docs/report/figures/trafik_bekleme_suresi.png)

![Saatte geçen araç, sabit ve adaptif](docs/report/figures/trafik_gecen_arac.png)

Bütün tablolar `docs/report/figures/` klasöründedir ve [Sonuç analizi](#sonuç-analizi) bölümündeki
komutla yeniden üretilebilir.

## Konum ve yol ağı

Simülasyon alanı İstanbul, Pendik, Sahil Bulvarı'dır. Üç sinyalize kavşak aynı ana yol üzerinde
arka arkayadır; birinde biriken kuyruk bir sonrakinin girişini doğrudan etkiler.

| Kavşak | Kesişim | Enlem, boylam | Önceki kavşağa uzaklık |
|---|---|---|---:|
| K1 | Künye Sokak – Sahil Bulvarı | 40.8578, 29.2739 | — |
| K2 | Bekçi Sokak – Sahil Bulvarı | 40.8566, 29.2768 | 274 m |
| K3 | İstasyon Caddesi / servis erişimi – Sahil Bulvarı | 40.8563, 29.2801 | 308 m |

- Yol geometrisi OpenStreetMap'ten alındı ve SUMO 1.29 araçlarıyla (OSM Web Wizard, `netconvert`)
  SUMO ağına çevrildi: `simulation/pendik_osm/osm_project.net.xml.gz` (111 düğüm, 255 yönlü kenar).
- Kodda SUMO kimliği yoktur. `K1`, `K2`, `K3` adlarının SUMO'daki sinyal ve şerit kimlikleriyle
  eşleşmesi [config/network.yaml](config/network.yaml) dosyasındadır. Başka bir ağa geçerken
  servislerin kodu değişmez; bu eşlemenin yanında sinyal planları, rotalar, SUMO ayar dosyaları ve
  eşikler yeni ağa göre yeniden hazırlanır.

![SUMO-GUI'de K1, K2 ve K3 kavşakları](docs/images/sumo-ag.png)

*Sahil Bulvarı koridorunun SUMO-GUI görüntüsü. K1, K2 ve K3 etiketleri sonradan eklendi.*

## Senaryolar

Her senaryo 1800 simülasyon saniyesi (30 dakika) sürer. Sabit ve adaptif koşular aynı tohumla
birebir aynı rota dosyalarını kullanır; iki mod arasındaki tek fark sinyal kontrolüdür.

| Senaryo | Tür | Trafik talebi |
|---|---|---|
| S1 | Normal (referans) | Kavşaklar çevresine odaklı rastgele yolculuklar, tohum başına 143 araç |
| S2 | Ana yolda talep artışı | S1 + 600–1200. saniyeler arasında Sahil Bulvarı'nda K1 → K2 → K3 yönünde 2 sn'de bir araç (300 araç) |
| S3 | Yan yoldan yüksek katılım | S1 + 600–1200. saniyeler arasında Bekçi Sokak'tan K2'ye 2 sn'de bir araç (300 araç) |

Rota dosyaları repodadır (`simulation/demand/`); koşudan önce bir şey üretmek gerekmez. Nasıl
üretildikleri: [docs/report/02-veri-ve-senaryo-hazirlama.md](docs/report/02-veri-ve-senaryo-hazirlama.md).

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

    SPARK["Spark Structured Streaming<br/>60 sn pencere, kavşak başına"]
    DEC["decision<br/>eşik tabanlı karar servisi"]
    CH[("ClickHouse<br/>traffic_raw, traffic_metrics,<br/>signal_events, kafka_rejected")]
    GRA["Grafana<br/>salt okunur grafana_ro"]
    ANA["analysis<br/>compare.py"]
    FIG["Tablolar ve grafikler<br/>docs/report/figures"]

    RUN -->|kavşak ölçümleri| RAW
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
    RUN -.->|tripinfo, summary| ANA
    ANA --> FIG
```

Servisler birbirini doğrudan çağırmaz; yalnızca dört Kafka topic'i üzerinden konuşur. Mesaj
biçimleri [docs/sozlesme.md](docs/sozlesme.md) dosyasında tanımlıdır.

| Topic | Yazan | Okuyan | İçerik |
|---|---|---|---|
| `traffic.raw` | runner | Spark, ClickHouse | Her simülasyon saniyesinde kavşak başına bir ölçüm: kuyruk, bekleme, hız, doluluk |
| `traffic.metrics` | Spark | decision, ClickHouse | Kavşak başına 60 sn'lik pencere ortalamaları |
| `signal.commands` | decision | runner | Plan kararı: hangi kavşağa hangi plan |
| `signal.events` | runner | ClickHouse | Simülasyonda uygulanan plan ve uçtan uca gecikme |

**Kontrol döngüsü** (yalnızca adaptif modda):

1. `runner` her simülasyon saniyesinde TraCI ile üç kavşağı ölçer ve `traffic.raw`'a yazar.
2. Spark ölçümleri koşu ve kavşak başına 60 sn'lik pencerelerde toplar, pencere kapanınca
   `traffic.metrics`'e yazar.
3. `decision` her pencereyi eşik kurallarına göre sınıflandırır. Plan değişmesi gerekiyorsa
   `signal.commands`'a karar yazar.
4. `runner` her adımda `signal.commands`'ı bekletmeden yoklar; gelen planı TraCI ile SUMO'da
   uygular ve `signal.events`'e "uygulandı" kaydı yazar.

Karar servisi SUMO'ya doğrudan bağlanmaz; Spark da karar vermez, yalnızca gösterge hesaplar. Analiz
ve kontrol katmanları bu yüzden birbirinden ayrıdır. Sabit modda karar servisi komut göndermez ve
`runner` `signal.commands`'ı dinlemez.

## Eşik mantığı ve sinyal planları

Kurallar [config/thresholds.yaml](config/thresholds.yaml) dosyasındadır; değiştirmek için kod
değişikliği gerekmez.

| Yoğunluk düzeyi | Koşul (60 sn'lik pencere ortalaması) |
|---|---|
| Yüksek | kuyruk ≥ 1,5 araç **veya** bekleme ≥ 46 sn |
| Orta | kuyruk ≥ 0,8 araç **veya** bekleme ≥ 18 sn |
| Düşük | diğer durumlar |

- **Ardışık pencere:** Plan, "yüksek" düzey art arda 2 pencere (120 sn) sürünce değişir. Tek
  pencerelik sıçramalar planı değiştirmez.
- **Plan seçimi:** Penceredeki kuyruk ≥ 3,5 araçsa ya da aynı anda en az 2 kavşak "yüksek"
  düzeydeyse ana yola öncelik veren `anayol`, değilse yan yola öncelik veren `yanyol` planı seçilir.
- **Minimum kontrol aralığı:** Bir kavşakta iki plan değişikliği arasında en az 180 simülasyon
  saniyesi (iki tam sinyal döngüsü) geçer.
- **Hysteresis:** Normal plana dönmek için kuyruğun ≤ 0,7 araç **ve** beklemenin ≤ 15 sn olması, bu
  durumun da art arda 2 pencere sürmesi gerekir. Yükselme ve dönüş eşikleri arasındaki bu boşluk,
  planın sınırda gidip gelmesini önler.
- **Eksik pencere:** Beklenen kaydın yarısından azını içeren pencereler (koşunun son, tek kayıtlı
  penceresi gibi) karar için kullanılmaz.

Her kavşakta üç sabit plan vardır ([simulation/net/plans.add.xml](simulation/net/plans.add.xml)).
Döngü süresi her planda 90 sn'dir; planlar yeşil süreyi ana yol ile yan yol arasında farklı paylaştırır.

| Plan | K1 ana yol / yan yol yeşili (sn) | K2 ve K3 ana yol / yan yol yeşili (sn) |
|---|---|---|
| `normal` | 33 / 33 | 39 / 39 |
| `anayol` | 49 / 15 | 58 / 20 |
| `yanyol` | 18 / 48 | 24 / 54 |

Eşiklerin nasıl seçildiği: [docs/report/03-threshold-mantigi.md](docs/report/03-threshold-mantigi.md).

## Kullanılan teknolojiler

Bütün imajlar tam sürüme sabittir (`latest` yok). İmajlara kurulan pip paketleri sha256 hash'iyle
doğrulanır (`--require-hashes`).

| Bileşen | Sürüm | Görevi |
|---|---|---|
| Docker Compose | Docker Desktop (WSL 2) | Bütün servisler tek `docker-compose.yml` dosyasında |
| SUMO (eclipse-sumo, traci, sumolib) | 1.29.0 | Mikroskobik trafik simülasyonu (`simulation/`) |
| OpenStreetMap | © OpenStreetMap katkıcıları, ODbL | Gerçek yol geometrisi |
| Apache Kafka | 4.3.2 (`apache/kafka`, KRaft, tek düğüm) | Gerçek zamanlı mesaj akışı, 4 topic |
| Apache Spark | 4.3.0 (Scala 2.13, Java 17, Python 3) | Pencere tabanlı akış analizi (`streaming/`) |
| spark-sql-kafka-0-10 | 4.3.0 | Spark'ın Kafka bağlayıcısı |
| pandas, numpy, pyarrow | 2.3.3, 2.2.6, 25.0.1 | Spark imajında, pencere durumu için |
| ClickHouse | 26.8.55.16 | Zaman serisi deposu (`infra/clickhouse/`) |
| Grafana | 13.3.2 | Canlı dashboard (`dashboards/`) |
| grafana-clickhouse-datasource | 4.25.0 | Grafana'nın ClickHouse eklentisi |
| Python | 3.12 (`python:3.12-slim`, digest'e sabit) | runner, decision ve analysis imajları |
| confluent-kafka | 2.16.2 | runner ve decision'ın Kafka istemcisi |
| PyYAML | 6.0.4 | Ayar dosyalarını okuma |
| matplotlib | 3.10.8 | Sonuç grafikleri (`analysis/`) |

## Klasör yapısı

```text
.
├── docker-compose.yml     Bütün servisler, kaynak sınırları ve sağlık kontrolleri
├── .env.example           Ayar ve şifre şablonu (.env olarak kopyalanır)
├── config/                Ağ eşlemesi, simülasyon, senaryo ve eşik ayarları (YAML)
├── simulation/            SUMO ağı, rotalar, sinyal planları, TraCI koşucusu (runner)
├── streaming/             Spark Structured Streaming işi ve testleri
├── decision/              Eşik tabanlı karar servisi
├── infra/clickhouse/      ClickHouse şeması ve salt okunur Grafana kullanıcısı
├── dashboards/            Grafana dashboard'u ve otomatik kurulum dosyaları
├── analysis/              Sistem metrikleri sorgusu ve sonuç analizi (compare.py, comparison/)
├── scripts/               Rotaları üreten ve ölçen yardımcı betikler
├── docs/                  Mesaj sözleşmesi, rapor bölümleri, tablolar ve grafikler
└── results/               Koşu çıktıları (git dışı, koşu sırasında oluşur)
```

Kökteki `requirements.txt`, SUMO'yu Docker olmadan yerel bir Python ortamında denemek içindir;
normal kullanımda gerekmez.

## Kurulum ve çalıştırma

### Gereksinimler

- **Docker Desktop** (Windows'ta WSL 2 altyapısıyla) ve **Git**. Başka bir şey kurulmaz; Python,
  Java, SUMO ve Spark konteynerlerin içindedir.
- **Bellek:** Deney sırasında konteynerlerin bellek sınırlarının toplamı ~8 GB'tır. 16 GB RAM'li
  bir bilgisayar önerilir.
- **Disk:** İmajlar için ~6 GB boş alan.
- **İnternet:** İlk açılışta imajlar ve Spark'ın Kafka bağlayıcısı indirilir.

Komutlar Windows PowerShell içindir. Bütün komutlar repo klasöründe çalıştırılır.

### 1. Repoyu klonlayın ve `.env` dosyasını oluşturun

```powershell
git clone https://github.com/Xatuhan/YazLab1-Proje2.git
cd YazLab1-Proje2
Copy-Item .env.example .env
```

`.env` dosyasını açıp üç örnek şifreyi (`CLICKHOUSE_PASSWORD`, `CLICKHOUSE_GRAFANA_PASSWORD`,
`GRAFANA_ADMIN_PASSWORD`) değiştirin; üçü birbirinden farklı olsun. `.env` repoya girmez.

### 2. Sistemi başlatın

```powershell
docker compose up -d
```

Bu tek komut Kafka'yı, ClickHouse'u, Grafana'yı, Spark işini ve karar servisini açar; topic'leri ve
tabloları kurar. İlk açılışta Spark ve karar servisi imajları derlendiği için birkaç dakika sürebilir.

### 3. Durumu kontrol edin

```powershell
docker compose ps
```

Beklenen durum: `kafka` ve `clickhouse` için `healthy`; `grafana`, `spark` ve `decision` için `Up`.
`kafka-init` ve `clickhouse-init` işini yapıp kapanır, listede görünmemeleri normaldir
(`docker compose ps -a` ile `Exited (0)` görülür).

Spark'ın akışı başlattığını görmek için:

```powershell
docker compose logs spark --tail 20
```

Günlükte `traffic-metrics akışı başladı: traffic.raw -> traffic.metrics` satırı görünmelidir.

### 4. Grafana'yı açın

Tarayıcıda `http://localhost:3000` adresine gidin. `.env`'deki `GRAFANA_ADMIN_USER` ve
`GRAFANA_ADMIN_PASSWORD` ile giriş yapın, **Dashboards > Adaptif trafik sinyali** panosunu açın.
İlk açılışta Grafana ClickHouse eklentisini kurarken sayfa birkaç dakika yanıt vermeyebilir.
Koşu başlatılana kadar panolar boştur; bir deney çalıştırmak için sonraki bölüme geçin.

### Durdurmak

```powershell
docker compose stop
```

Veriler volume'larda korunur; `docker compose up -d` kaldığı yerden açar. Çalışmadığınız zamanlarda
durdurun: Spark boştayken de koşu sonunu yakalamak için 2 sn'de bir kontrol yapar.

### Servisler

| Servis | Görevi | Bilgisayardan erişim |
|---|---|---|
| `kafka` | Tek düğümlü Kafka (KRaft) | `localhost:9094` (konteynerler arası `kafka:9092`) |
| `kafka-init` | 4 topic'i `.env`'deki adlarla kurar, sonra kapanır | — |
| `clickhouse` | Zaman serisi deposu; üç topic'i Kafka'dan kendisi okur | `http://localhost:8123` |
| `clickhouse-init` | Tabloları `infra/clickhouse/schema/01_schema.sql`'den kurar, sonra kapanır | — |
| `grafana` | Dashboard | `http://localhost:3000` |
| `spark` | Pencere göstergeleri (`streaming/stream.py`) | — |
| `decision` | Eşik tabanlı karar servisi (`decision/service.py`) | — |
| `runner` | SUMO koşucusu; "deney" profilinde, yalnızca `docker compose run` ile başlar | — |
| `analysis` | Sonuç analizi; "analiz" profilinde, yalnızca `docker compose run` ile başlar | — |

Portlar yalnızca `127.0.0.1`'e açılır; ağdaki başka bilgisayarlar erişemez. Her servisin bellek ve
işlemci sınırı `docker-compose.yml` içindedir.

## Deneyleri çalıştırma

Sistem `docker compose up -d` ile açıkken koşular `runner` servisiyle çalıştırılır. Hız katsayısı 5
olduğu için 1800 saniyelik bir koşu ~6 dakika sürer.

### Tek koşu (sunum ve deneme için)

```powershell
docker compose run --rm runner python -u simulation/runner.py --scenario S2 --seed 1 --mode adaptive
```

Koşunun kimliği `s2_adaptive_1` olur ve Grafana'da üstteki **Koşu** listesinden seçilir. Bu koşuda
yoğunluk 600. saniyeden sonra artar; K1 ve K3 ~790. saniyede, K2 ~910. saniyede `anayol` planına geçer.

Aynı kimlikle ikinci kez koşmak ClickHouse'ta eski ve yeni satırları karıştırır. Koşuyu tekrarlarken
kimliğe bir etiket ekleyin (harf, rakam ve `_ . : -`). Aşağıdaki koşunun kimliği `s2_adaptive_1_demo`
olur:

```powershell
docker compose run --rm -e SIM_RUN_TAG=demo runner python -u simulation/runner.py --scenario S2 --seed 1 --mode adaptive
```

### Bütün deney matrisi (18 koşu)

Önce tek senaryoyu (6 koşu, ~40 dk) deneyin:

```powershell
docker compose run --rm runner python -u simulation/experiments.py --scenarios S1
```

Sonra 18 koşunun hepsini çalıştırın (~2 saat; bilgisayarın uyku moduna geçmediğinden emin olun):

```powershell
docker compose run --rm runner python -u simulation/experiments.py
```

Yarım kalan bir seriyi kaldığı yerden sürdürmek için komutun sonuna `--skip-existing` eklenir.

Her koşunun SUMO çıktıları (`tripinfo.xml`, `summary.xml`, `stats.xml`) `results/<koşu kimliği>/`
altına yazılır. Ayarlar [config/simulation.yaml](config/simulation.yaml) dosyasındadır.

## Grafana ile izleme

Dashboard ve ClickHouse bağlantısı açılışta dosyalardan kendiliğinden kurulur; elle ayar gerekmez.
Pano 5 sn'de bir yenilenir.

| Bölüm | Gösterdiği |
|---|---|
| Kavşakların anlık durumu | Her kavşağın son penceredeki kuyruğu ve beklemesi (renk eşikleri karar servisiyle aynı: 0,8 ve 1,5 araç), son veriden bu yana geçen süre |
| Seçili sinyal planı | Her kavşağın geçerli planı, uygulandığı an ve uçtan uca gecikmesi |
| Kuyruk ve bekleme | Kavşak başına bir çizgi; her nokta bir pencere |
| Kontrol değişiklikleri | Kavşak başına bir şerit; plan her değiştiğinde renk değişir |
| Gecikme | Uçtan uca gecikme (yalnızca adaptif modda, plan değiştiğinde) ve işleme gecikmesi |

- Üstteki **Koşu** listesinden koşu seçilir; en yeni koşu en üsttedir.
- Zaman ekseni gerçek saattir. Eski bir koşuya bakarken sağ üstteki zaman aralığını o koşunun
  saatine göre genişletin.

![Plan değişimlerinin zaman çizelgesi](docs/images/grafana-plan-degisimi.png)

*S2 adaptif koşusunun sonu: K1 ve K3 793., K2 913. simülasyon saniyesinde `normal` planından `anayol` planına
geçti.*

![Uçtan uca ve işleme gecikmesi](docs/images/grafana-gecikme.png)

*Aynı koşunun gecikmeleri. İşleme gecikmesi grafiğinin sonundaki sıçrama, yeni kayıt gelmediği için
süre aşımıyla kapanan son iki penceredir.*

## Sonuç analizi

### Sistem metrikleri

Koşular bittikten sonra ClickHouse'taki veriden akış hızını, sürekliliği ve gecikmeleri hesaplar.
`--param_runs` hangi koşuların hesaplanacağını düzenli ifade olarak alır; aşağıdaki 18 deney
koşusunu seçer (`'^s2_'` yalnız S2'yi):

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --queries-file /analysis/system_metrics.sql --param_runs='^s[123]_(fixed|adaptive)_[0-9]+' --format PrettyCompactMonoBlock
```

| Tablo | Gösterdiği |
|---|---|
| 1. Akış hızı | Koşu başına ham kayıt, saniyede kayıt, beklenen kayda göre tamlık |
| 2. Süreklilik, ham | Kayıp ya da tekrarlanan kayıt, kaydı olmayan simülasyon saniyeleri |
| 3. Süreklilik, pencere | Gelmeyen, iki kez gelen ve eksik kayıtlı pencereler |
| 4. Gecikme, koşu başına | Aktarım, işleme ve uçtan uca gecikme: ortalama, p50, p95, en yüksek |
| 5. Mod başına | Sabit ve adaptif modun akış hızı ve gecikmesi |
| 6. Reddedilen mesajlar | Sözleşmeye uymayan mesajlar, topic başına |

Koşunun ilk ve son penceresi kısmidir (ilk pencerede 59, `[1800,1860)` penceresinde 1 kayıt); bunlar
ayrı sayılır. Koşunun son iki penceresi yeni kayıt gelmediği için 30 sn'lik süre aşımıyla kapanır;
en yüksek gecikmeyi bunlar belirler, p50 ve p95 koşu ortasını gösterir.

### Sabit ve adaptif karşılaştırması (`analysis/compare.py`)

Tabloları ve grafikleri Docker içinde üretir; bilgisayara Python paketi kurulmaz. İlk çalıştırmada
~400 MB'lık imaj derlenir.

- **Trafik:** SUMO çıktılarından senaryo ve mod başına tohum ortalamaları ve adaptifin yüzde
  değişimi. Bekleme, yolculuk süresi, kuyruk ve duruşta azalma; geçen araç ve hızda artış iyileşmedir.
- **Aynı araçlar:** Ortalamalar yalnızca yolculuğunu bitiren araçlardan hesaplanır; adaptif mod daha
  çok aracı bitirince ortalama yanıltabilir. Bu yüzden iki modda da yolculuğunu bitiren araçlar
  kimlikle eşleştirilip ayrıca karşılaştırılır.
- **Sistem:** yukarıdaki sistem metrikleri, ClickHouse'tan.

Rapordaki tablo ve grafikler (`docs/report/figures/`) 18 `_b18` koşusundan şu komutla üretildi:

```powershell
docker compose run --rm analysis --trafik docs/report/figures/traffic_metrics_b18.csv --cikti docs/report/figures --kosular '_b18$'
```

Bu komut koşuların ClickHouse'ta ve `results/` altında olmasını ister. Yalnızca repodaki veriyle
trafik tablolarını üretmek için (ClickHouse ve `results/` gerekmez; çıktı `results/analiz/` altına):

```powershell
docker compose run --rm analysis --trafik docs/report/figures/traffic_metrics_b18.csv --kosular '_b18$' --sistem-yok --ayni-arac-yok
```

| Seçenek | Ne yapar |
|---|---|
| `--trafik <dosya>` | Trafik CSV'si (varsayılan `analysis/data/traffic_metrics.csv`) |
| `--cikti <klasör>` | Çıktı klasörü (varsayılan `results/analiz`, git dışı) |
| `--kosular '<desen>'` | Hangi koşular, düzenli ifade (varsayılan 18 deney koşusu) |
| `--sistem-yok` | ClickHouse'a bağlanmaz, yalnızca trafik tabloları |
| `--tripinfo <klasör>` | Koşu klasörlerinin yeri, aynı araçlar için (varsayılan `results`) |
| `--ayni-arac-yok` | Aynı araçlar karşılaştırmasını yapmaz |

Çıktılar: `sonuclar.md` (bütün tablolar), `trafik_karsilastirma.csv`, `trafik_ayni_araclar.csv`,
`sistem_*.csv`, gösterge başına `trafik_*.png` ve `sistem_gecikme.png`.

## Testler

Spark pencere hesabının testleri Spark konteynerinde çalışır (~1 dakika):

```powershell
docker compose run --rm --no-deps -v "${PWD}/docs:/opt/docs:ro" spark /opt/spark/bin/spark-submit --master "local[2]" --py-files /opt/app/windowing.py,/opt/app/stream.py /opt/app/tests/test_windowing.py
```

Testler örnek veri dosyasının (`docs/ornek_raw.jsonl`) pencerelerini elle hesaplanmış değerlerle
karşılaştırır. Ayrıca art arda iki koşuyu, geç gelen ve bozuk kaydı, koşu sonunda son pencerenin
yazılmasını, hiçbir pencerenin iki kez yazılmamasını ve çıkan mesajın sözleşmeye uymasını denetler.

## Ayarlar

Yapılandırma kodun içinde değildir. Kafka adresi, topic adları, portlar ve şifreler `.env`'den;
ağ, senaryo ve eşik ayarları `config/` altındaki YAML dosyalarından okunur.

| Dosya | İçerik |
|---|---|
| `.env` | Portlar, topic adları, şifreler, Spark pencere ayarları |
| [config/network.yaml](config/network.yaml) | K1–K3'ün SUMO sinyal kimlikleri ve ölçülen gelen şeritler |
| [config/simulation.yaml](config/simulation.yaml) | Süre, adım, hız katsayısı, senaryolar, tohumlar, modlar |
| [config/scenarios.yaml](config/scenarios.yaml) | S2 ve S3'ün ek akışları |
| [config/thresholds.yaml](config/thresholds.yaml) | Yoğunluk eşikleri, karar kuralları, hysteresis, plan seçimi |

`.env`'deki pencere ayarları:

| Ayar | Varsayılan | Anlamı |
|---|---|---|
| `METRICS_WINDOW_SECONDS` | 60 | Pencere süresi, simülasyon saniyesi |
| `METRICS_LATENESS_SECONDS` | 5 | Geç kayıt payı: kavşağın en yeni kaydı pencere sonunu bu kadar geçince pencere yazılır |
| `METRICS_IDLE_TIMEOUT_SECONDS` | 30 | Koşu sonu: bu kadar gerçek saniye kayıt gelmezse açık pencereler yazılır |
| `METRICS_TRIGGER_SECONDS` | 2 | Spark'ın yeni veriyi ve koşu sonunu kontrol aralığı |

Topic adları üç yerde aynı olmalıdır: `.env`, [docs/sozlesme.md](docs/sozlesme.md) ve ClickHouse'un
Kafka tabloları. ClickHouse adları `.env`'den alır; topic adı değişirse yalnızca `.env` düzenlenir.

## Veri hattının ayrıntıları

### Kafka'yı konsoldan izlemek

Topic listesi:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Ham akışı ya da pencere göstergelerini izlemek (çıkış Ctrl+C):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic traffic.raw --from-beginning
```

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic traffic.metrics --from-beginning --formatter-property print.key=true
```

Simülasyon olmadan örnek veriyle denemek (18 kayıt gönderir, Spark'ın okuduğunu gösterir):

```powershell
cmd /c "docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic traffic.raw < docs\ornek_raw.jsonl"
docker compose logs spark --tail 40
```

Dosya `cmd` yönlendirmesiyle gönderilir. `Get-Content ... |` kullanmayın: Windows PowerShell 5.1
ilk satırın başına görünmez bir BOM ekler, o satır geçersiz JSON olur ve reddedilir.

### Pencere göstergeleri (Spark)

Spark, `traffic.raw`'daki kayıtları koşu ve kavşak başına simülasyon saatine göre pencerelere ayırır.
Her pencere için ortalama kuyruk, bekleme, hız ve doluluk, kayıt sayısı ve penceredeki ilk ölçümün
üretildiği an hesaplanır. Sonuç `traffic.metrics`'e pencere başına bir JSON mesajı olarak yazılır;
mesaj anahtarı `junction_id`'dir.

- Pencere, kavşağın en yeni kaydı pencere sonunu gecikme payı kadar geçince yazılır (60 + 5
  simülasyon saniyesi; hız katsayısı 5 ile ~13 gerçek saniye).
- Her pencere bir kez yazılır. Art arda çalışan koşular (`sim_time` her koşuda 0'dan başlar)
  birbirini etkilemez. Kapanmış bir pencereye sonradan gelen kayıt atılır.
- Spark okuduğu yeri ve açık pencereleri `spark-checkpoint` volume'unda saklar; yeniden
  başlatılınca kaldığı yerden devam eder.
- Spark'ın hazır `window()` + `withWatermark()` ikilisinin neden kullanılmadığı
  `streaming/windowing.py` dosyasının başında açıklanmıştır.

### ClickHouse tabloları

ClickHouse üç topic'i Kafka'dan kendisi okur; ayrı bir aktarım servisi yoktur.

| Tablo | İçerik |
|---|---|
| `traffic_raw` | Ham ölçümler (`traffic.raw`) |
| `traffic_metrics` | Spark'ın pencere göstergeleri, gelen her kopyayla |
| `traffic_metrics_dedup` | Pencere başına tek satır; sorgular ve Grafana bunu kullanır |
| `signal_events` | Uygulanan sinyal planları ve uçtan uca gecikme |
| `kafka_rejected` | Bozuk JSON ya da eksik alanlı mesajlar, hata nedeniyle |

- Sözleşmeye uymayan mesajlar sessizce atılmaz, `kafka_rejected`'a yazılır. Spark da aynı kuralla
  kendi girişini denetler.
- `traffic_metrics_dedup` tablosundaki `processing_delay_ms` işleme gecikmesidir: pencerenin
  ClickHouse'a varışı − penceredeki ilk ölçümün üretildiği an. `copies` 1'den büyükse pencere
  Kafka'ya tekrar yazılmıştır (Spark çöküp kalktığında olabilir); tablo ilk geleni kullanır.

Sorgu denemek (kullanıcı ve şifre konteynerin ortamından okunur):

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --query "SELECT run_id, junction_id, window_start, avg_queue, processing_delay_ms FROM traffic_metrics_dedup ORDER BY run_id, junction_id, window_start LIMIT 20"
docker compose exec clickhouse clickhouse-client --database traffic --query "SELECT run_id, junction_id, plan_id, sim_time, end_to_end_ms FROM signal_events ORDER BY run_id, sim_time"
```

**Bir koşuyu aynı kimlikle yeniden çalıştırmak:** Önce o koşunun satırlarını silin, yoksa yeni ve
eski pencereler karışır. Örnek, `s2_adaptive_1` için (silme geri alınamaz):

```powershell
docker compose exec clickhouse clickhouse-client --database traffic --param_run=s2_adaptive_1 --multiquery --query "DELETE FROM traffic_raw WHERE run_id = {run:String}; DELETE FROM traffic_metrics WHERE run_id = {run:String}; DELETE FROM signal_events WHERE run_id = {run:String};"
```

Silmek yerine `SIM_RUN_TAG` ile yeni bir kimlik vermek daha güvenlidir (bkz. [Tek koşu](#tek-koşu-sunum-ve-deneme-için)).

**Şemayı değiştirmek:** `clickhouse-init` yalnızca olmayan tabloyu kurar; var olan bir tablo ya da
view, SQL dosyası değişince kendiliğinden güncellenmez. Değişen nesneyi silip
`docker compose up clickhouse-init` çalıştırın. Asıl tabloyu silmek içindeki veriyi de siler.

### Akışı sıfırlamak

Kafka'daki mesajları ve Spark'ın konumunu birlikte siler; ClickHouse ve Grafana verisine dokunmaz.
İkisi birlikte silinmelidir: biri kalırsa Spark'ın sakladığı konum Kafka'daki veriyle uyuşmaz.
Geri alınamaz.

```powershell
docker compose rm -sf kafka kafka-init spark
docker volume rm yazlab-trafik_kafka-data yazlab-trafik_spark-checkpoint
docker compose up -d
```

ClickHouse'u da boşaltmak için ilk satıra `clickhouse`, ikinci satıra `yazlab-trafik_clickhouse-data`
ekleyin; tablolar `up`'ta yeniden kurulur.

## Güvenlik

- Bütün portlar yalnızca `127.0.0.1`'e açılır; Docker API ağa açılmaz.
- Şifreler yalnızca `.env`'dedir; repoya `.env.example` girer.
- Konteynerlerdeki uygulama süreçleri root olmayan kullanıcıyla çalışır.
- Grafana ve analiz ClickHouse'a yalnızca okuma yetkisi olan `grafana_ro` kullanıcısıyla bağlanır
  (`infra/clickhouse/users.d/grafana_ro.xml`). Bu kullanıcı yazamaz, silemez, Kafka tablolarından
  mesaj çekemez; sorgu başına en çok 60 sn ve 512 MB kullanabilir.
- Kafka'dan gelen veri güvenilmez kabul edilir; Spark ve ClickHouse aynı kuralla doğrular, bozuk
  mesajlar `kafka_rejected`'a yazılır.
- Sorgulara değer parametreyle verilir (`--param_`); metin birleştirmeyle sorgu kurulmaz.
- Grafana'nın kullanım istatistiği gönderimi ve güncelleme kontrolü kapalıdır.
- Kafka trafiği yalnızca Docker'ın iç ağında şifresizdir; yerel kurulum için bilinçli bir kabuldür.

## Sık karşılaşılan sorunlar

**`.env eksik` hatası:** `.env` dosyası yok. `Copy-Item .env.example .env` çalıştırın.

**Port kullanımda (`port is already allocated`):** 3000, 8123 ya da 9094 portunu başka bir program
kullanıyor. `.env`'de `GRAFANA_PORT`, `CLICKHOUSE_HTTP_PORT` ya da `KAFKA_EXTERNAL_PORT` değerini
değiştirip `docker compose up -d` çalıştırın. Grafana'nın adresi de yeni porta göre değişir
(ör. `http://localhost:3001`).

**Grafana şifresi kabul edilmiyor:** Grafana yönetici şifresini ilk açılışta kaydeder; `.env`'de
sonradan yapılan değişiklik etkili olmaz. İlk açılıştaki şifreyi kullanın.

**Grafana'da veri yok:** Koşu başlatılmamış olabilir ya da zaman aralığı koşunun saatini
kapsamıyordur. Üstteki **Koşu** listesinden koşuyu seçin ve sağ üstteki zaman aralığını genişletin.
ClickHouse'ta satır olup olmadığına [ClickHouse tabloları](#clickhouse-tabloları) bölümündeki
sorgularla bakın.

**`decision` sürekli yeniden başlıyor:** Kafka kapalıyken açılırsa bağlanamaz. Sistemi
`docker compose up -d` ile bütün olarak başlatın.

**Sertifika hataları: Grafana eklentisi kurulamıyor, Spark paket indiremiyor, imaj derlenirken pip
`CERTIFICATE_VERIFY_FAILED` veriyor:** Günlükte `x509: certificate signed by unknown authority` ya da
`PKIX path building failed` görünür. Nedeni, HTTPS trafiğini araya girerek inceleyen bir antivirüstür
(ör. Norton Web Shield); konteynerler onun kök sertifikasını tanımaz. TLS doğrulamasını kapatmayın.
Bunun yerine antivirüsün kök sertifikasını yalnızca kendi bilgisayarınızda konteynerlere tanıtın:

1. Kök sertifikayı Windows'tan PEM olarak dışa aktarın ve `certs/antivirus-root.crt` olarak kaydedin
   (`certmgr.msc` > Güvenilen Kök Sertifika Yetkilileri > sertifika > Tüm Görevler > Dışarı Aktar >
   "Base-64 kodlanmış X.509").
2. Spark (Java) için sertifika deposu oluşturun:

   ```powershell
   docker run --rm --entrypoint sh -v "${PWD}/certs:/certs" apache/spark:4.3.0-scala2.13-java17-python3-ubuntu -c 'cp $JAVA_HOME/lib/security/cacerts /certs/truststore.jks && keytool -importcert -noprompt -alias antivirus-root -file /certs/antivirus-root.crt -keystore /certs/truststore.jks -storepass changeit'
   ```

3. Repo kökünde `docker-compose.override.yml` dosyasını oluşturun (Compose onu kendiliğinden
   birleştirir):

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
     decision:
       build:
         secrets:
           - extra_ca
     runner:
       build:
         secrets:
           - extra_ca
     analysis:
       build:
         secrets:
           - extra_ca
   secrets:
     extra_ca:
       file: ./certs/antivirus-root.crt
   ```

4. Daha önce sertifikasız derlenmeye çalışılan imajları yeniden derleyip sistemi açın:

   ```powershell
   docker compose build spark decision
   docker compose up -d
   ```

`extra_ca`, imajlar derlenirken pip'in paket indirmesi içindir; sertifika yalnızca derleme anında
kullanılır, imaja yazılmaz. `certs/` ve `docker-compose.override.yml` `.gitignore`'dadır; repoya
girmez, başka bilgisayarı etkilemez. `changeit`, Java sertifika deposunun herkesçe bilinen varsayılan
şifresidir; depoda yalnızca açık sertifikalar bulunur.

## Rapor ve belgeler

Rapor bölümleri `docs/report/` altındadır:

| Bölüm | Dosya |
|---|---|
| Giriş: problem tanımı ve amaç | [00-giris-ve-problem-tanimi.md](docs/report/00-giris-ve-problem-tanimi.md) |
| 1. Seçilen gerçek konum ve SUMO yol ağı | [01-konum-ve-ag.md](docs/report/01-konum-ve-ag.md) |
| 2. Veri ve senaryo hazırlama | [02-veri-ve-senaryo-hazirlama.md](docs/report/02-veri-ve-senaryo-hazirlama.md) |
| 3. Eşik mantığı ve sinyal kontrol kuralları | [03-threshold-mantigi.md](docs/report/03-threshold-mantigi.md) |
| 4. Deneysel tasarım | [04-deneysel-tasarim.md](docs/report/04-deneysel-tasarim.md) |
| 5. Yazılım mimarisi, veri hattı ve izleme | [05-veri-hatti-ve-izleme.md](docs/report/05-veri-hatti-ve-izleme.md) |
| 6. Sonuçlar ve tartışma | [06-sonuclar-ve-tartisma.md](docs/report/06-sonuclar-ve-tartisma.md) |

Diğer belgeler:

| Belge | İçerik |
|---|---|
| [docs/sozlesme.md](docs/sozlesme.md) | Dört topic'in mesaj biçimi ve gecikme ölçümünün tanımı |
| [docs/signal-plans.md](docs/signal-plans.md) | Sinyal planlarının faz süreleri |
| [docs/threshold-tuning.md](docs/threshold-tuning.md) | Eşik değerlerinin ayarlanma notları |
| [docs/s1-baseline.md](docs/s1-baseline.md), [docs/s2-s3-scenarios.md](docs/s2-s3-scenarios.md) | Senaryoların üretimi ve doğrulanması |
| [docs/docker-services.md](docs/docker-services.md) | `runner` ve `decision` servislerinin Docker notları |

## Atıflar

- Harita verisi: © OpenStreetMap katkıcıları, [Open Database License (ODbL)](https://opendatacommons.org/licenses/odbl/).
- Simülasyon: [Eclipse SUMO](https://eclipse.dev/sumo/).
- Diğer bütün açık kaynak bileşenler ve sürümleri [Kullanılan teknolojiler](#kullanılan-teknolojiler)
  tablosundadır.
