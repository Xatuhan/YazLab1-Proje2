# 2. Veri ve Senaryo Hazırlama

## 2.1 Simülasyon ayarları ve hız katsayısı gerekçesi

Tüm deneylerin ortak simülasyon parametreleri `config/simulation.yaml` dosyasında tutulmaktadır:

- **Simülasyon süresi:** `1800` saniye (`30` dakika)
- **Adım uzunluğu (`step_length_seconds`):** `1` saniye
- **Örnekleme aralığı (`raw_sample_interval_seconds`):** `1` saniye (`60` saniyelik Spark penceresi başına kavşak başına `60` ham kayıt)
- **SUMO çalışma tohumu (`random_seed`):** `42` (sabit zamanlı ve adaptif koşular arasında başlangıç ve mikroskopik rastgelelik koşullarının aynı kalması için)
- **Hız katsayısı (`speed_factor`):** `5`

**Hız katsayısı (`5`) seçim gerekçesi:**
- SUMO sınırlandırılmadan en yüksek hızda koşturulduğunda simülasyon saniyeleri gerçek zamandan yüzlerce kat hızlı akmakta, Spark pencere hesaplaması ve karar servisi tepki verene kadar simülasyondaki trafik durumu çoktan değişmiş olmaktadır.
- Gerçek zamanlı (`speed_factor = 1`) çalıştırıldığında `1800` saniyelik tek bir koşu `30` dakika, `18` koşudan oluşan deney matrisi ise `9` saat sürmektedir.
- `speed_factor = 5` seçildiğinde her simülasyon saniyesi yaklaşık `0,2` gerçek saniyeye karşılık gelir (`simulation/runner.py` adım içi TraCI/Kafka işlem süresini bekleme süresinden düşer). Böylece tek koşu yaklaşık `6` dakika, `18` koşunun tamamı ise yaklaşık `1,8–2` saat sürmekte ve gerçek zamanlı veri hattı gecikmesi anlamlı biçimde gözlenebilmektedir.

## 2.2 Kavşak telemetrisi ve ortak ölçüm sözleşmesi

`simulation/runner.py` her örnekleme adımında `config/network.yaml` içindeki gelen şeritlerden (`incoming_lanes`) dört ham göstergeyi toplayıp `traffic.raw` topic’ine yazar:

- **`queue` (adet):** Gelen şeritlerde hızı durma eşiğinin altındaki araç sayısının toplamı (`lane.getLastStepHaltingNumber`).
- **`waiting` (saniye):** O anda gelen şeritlerde bulunan araçların `vehicle.getWaitingTime()` değerlerinin toplamı.
- **`speed` (m/s):** Gelen şeritlerdeki araçların ortalama hızı (şeritler boşken şeritlerin ortalama serbest akış hızı).
- **`occupancy` (% `0–100`):** TraCI `lane.getLastStepOccupancy` ham değerini (`0–1` oranı) şerit uzunluğu ile ağırlıklandırarak yüzdeye çevirir (`100 × Σ(doluluk × şerit_uzunluğu) / Σ(şerit_uzunluğu)`). Böylece kısa yan yol şeritlerinin kavşak geneli doluluk ortalamasını orantısız büyütmesi önlenir; yan yol tıkanması ise ayrıca `queue` ve `waiting` eşikleri üzerinden izlenir.

## 2.3 Trafik senaryoları ve talep üretimi

Her senaryo `1, 2, 3` talep tohumlarıyla üretilmiş olup `fixed` ve `adaptive` modlarda bire bir aynı `.rou.xml` dosyalarını kullanır (`config/scenarios.yaml`, `simulation/demand/`):

| Senaryo | Tür | Temel Talep | Ek Akış / Bozulma | Toplam Ek Araç |
|---|---|---|---|---:|
| **S1** | Normal (referans) | Odaklı `randomTrips` (`143` araç/tohum) | Yok | `0` |
| **S2** | Yoğunluk artışı | S1 (`143` araç/tohum) | `600–1200 sn` Sahil Bulvarı doğu yönü (`K1 → K2 → K3`, `period = 2.0 sn`) | `300` |
| **S3** | Yerel bozulma | S1 (`143` araç/tohum) | `600–1200 sn` Bekçi Sokak → `K2` → Sahil Bulvarı (`period = 2.0 sn`) | `300` |

### S1: Normal senaryo
- Ağın tamamı korunurken talep yalnızca `K1`–`K3` sinyal yaklaşımlarının `250 m` çevresindeki yolcu kenarlarına odaklanmıştır (`scripts/generate_s1_focus_weights.py`).
- `scripts/generate_s1.py` (SUMO `randomTrips.py`: `--fringe-factor 5`, `--insertion-density 12`, `--min-distance 300`, `--validate`, `--remove-loops`) ile `1`, `2` ve `3` tohumları için `143`’er araçlık geçerli rota dosyaları üretilmiştir (`simulation/demand/s1_seed{1..3}.rou.xml`).

### S2: Ana yol talep artışı
- S1 üzerine `600–1200` saniye aralığında `173490331` kenarından başlayıp `K1`, `K2` ve `K3` üzerinden doğu yönünde `860709474#0` kenarına giden 7 kenarlı ana yol akışı eklenmiştir (`simulation/demand/s2_flow.rou.xml`, `period = 2.0 sn`, `1800 araç/saat`).
- İlk denemede `period = 1.0 sn` uygulanmış, ancak bir tohumda araç teleportuna yol açtığı için teleportsız ve kararlı kuyruk üreten `period = 2.0 sn` değeri benimsenmiştir.

### S3: Yan yol katılımı (bozulma senaryosu) ve seçim gerekçesi
- Proje kapsamındaki iki bozulma seçeneğinden (*tek şerit kapatma* veya *yan yoldan yüksek katılım*) **yan yoldan yüksek katılım** seçilmiştir.
- **Seçim gerekçesi:** Ağdaki yan kollar ve bazı yaklaşım bağlantıları tek şeritlidir; şerit kapatma kapasiteyi tamamen sıfırlayarak yapay kilitlenme ve teleport üretme riski taşımaktadır. Buna karşılık Bekçi Sokak üzerinden `K2`’ye yönlendirilen yüksek katılım (`213280366#2 → -653978200#0 → -860709483#0 → 213268474#0 → 213268474#1 → 880759187#0`, `600–1200 sn`, `period = 2.0 sn`, `simulation/demand/s3_flow.rou.xml`) `K1` ve `K3`’ü düşük seviyede bırakırken tıkanmayı yalnızca `K2`’de yoğunlaştırarak eşik tabanlı karar servisinin yerel plan (`yanyol`) seçebilme yeteneğini doğrudan sınamaktadır.
- `period = 3.0 sn` denemesi yan yolda yeterince belirgin birikme oluşturmadığı için `2.0 sn` periyot seçilmiştir. Tüm `S1`–`S3` yapılandırmaları hem başsız (`sumo`) hem `SUMO-GUI` üzerinde `1800` saniyeye kadar `0` rota hatası ve `0` teleport ile doğrulanmıştır.
