# 4. Deneysel Tasarım

## 4.1 Deney matrisi ve çalıştırma düzeni

Sistemin başarımını ölçmek amacıyla `simulation/experiments.py` ile tam faktöriyel bir deney matrisi kurulmuştur:

- **Matris boyutu:** `3` senaryo (`S1`, `S2`, `S3`) × `2` kontrol modu (`fixed`, `adaptive`) × `3` talep tohumu (`1`, `2`, `3`) = **`18` tam koşu**.
- **Koşu kimliği (`run_id`):** Her deney `<senaryo>_<mod>_<tohum>` biçiminde adlandırılır (ör. `s2_fixed_1`, `s2_adaptive_1`). Aynı kimlikle tekrar koşu yapıldığında ClickHouse’da satırların karışmasını önlemek için `simulation/runner.py` uyarı üretir ve isteğe bağlı `--run-tag` (`SIM_RUN_TAG`) parametresini destekler.
- **Konteynerleştirilmiş çalışma ortamı:** Tüm servisler (`kafka`, `spark`, `clickhouse`, `grafana`, `decision` ve `deney` profilindeki `runner`) Docker Compose üzerinden aynı ayar dosyaları (`config/*.yaml`, `.env`) ile başlatılır (`simulation/Dockerfile`, `decision/Dockerfile`).

## 4.2 Sabit zamanlı ve adaptif modların karşılaştırma yapısı

İki yöntemin yalnızca sinyal kontrol kararından kaynaklanan farkını izole edebilmek için veri hattı her iki modda da aynı tutulmuştur:

- **Sabit zamanlı kontrol (`fixed`):**
  - Koşunun başında `K1`, `K2` ve `K3` kavşaklarına `normal` planı atanır ve başlangıç olayı `signal.events` topic’ine `end_to_end_ms = null` ile yazılır.
  - Simülasyon boyunca `simulation/runner.py` her saniye `traffic.raw` mesajlarını üretir; Spark pencereleri hesaplayıp `traffic.metrics` topic’ine yazar ve tüm kayıtlar ClickHouse’a aktarılır.
  - Ancak `decision/service.py` `enabled_modes: [adaptive]` kuralı gereği `fixed` koşular için komut üretmez; `runner.py` da `signal.commands` tüketmez. Böylece kavşaklar `1800` saniye boyunca `normal` sabit süreleriyle çalışır.
- **Adaptif kontrol (`adaptive`):**
  - Başlangıç planı (`normal`) ve veri toplama hattı `fixed` ile bire bir aynıdır.
  - Farklı olarak `decision/service.py` `traffic.metrics` pencerelerini değerlendirip eşik, ardışık pencere, hysteresis ve minimum kontrol aralığı kurallarına göre `signal.commands` üretir; `runner.py` da her simülasyon adımında bekleyen komutları TraCI ile SUMO’ya uygular ve `signal.events` kaydı düşer.

## 4.3 Adil karşılaştırma koşulları (kontrol edilen değişkenler)

PDF Madde 7 doğrultusunda `fixed` ve `adaptive` koşular arasındaki tek bağımsız değişken sinyal kontrol stratejisidir; diğer tüm koşullar sabitlenmiştir:

| Kontrol Edilen Parametre | Sabitlenen Değer / Kaynak |
|---|---|
| Yol ağı ve geometri | `simulation/pendik_osm/osm_project.net.xml.gz` |
| Başlangıç sinyal planı (`t = 0`) | `simulation/net/plans.add.xml` içindeki `normal` planı |
| Araç talebi ve rotalar | Aynı `(senaryo, tohum)` çifti için özdeş `.rou.xml` dosyaları (`s1_seed{1..3}.rou.xml`, `s2_flow.rou.xml`, `s3_flow.rou.xml`) |
| Simülasyon süresi ve adımı | `begin = 0 sn`, `duration = 1800 sn`, `step_length = 1 sn` |
| Örnekleme ve hız katsayısı | `raw_sample_interval_seconds = 1 sn`, `speed_factor = 5` |
| Mikroskopik rastgelelik tohumu | SUMO `--seed 42` (`config/simulation.yaml` → `random_seed: 42`) |

## 4.4 Ölçülen trafik metrikleri ve sistem gecikmeleri

Her koşuda `results/<run_id>/` dizinine SUMO `tripinfo.xml`, `summary.xml` ve `stats.xml` çıktıları yazılır. `simulation/traffic_metrics.py` betiği `18` koşunun tamamını (`0` teleport ve eksiksiz `1800` saniye doğrulamasıyla) işleyerek `analysis/data/traffic_metrics.csv` dosyasında koşu başına tek satırlık özet üretir (PDF Madde 8):

1. **Ortalama bekleme süresi (`avg_waiting_time_s`):** `tripinfo.xml` içindeki araç bazlı `waitingTime` değerlerinin varış yapan araçlar üzerindeki ortalaması (`sn`).
2. **Kuyruk uzunluğu (`avg_queue_vehicles`, `max_queue_vehicles`):** `summary.xml` içindeki adım bazlı duran araç (`halting`) sayısının `1800` adım boyunca ortalaması ve en yüksek değeri (`araç`).
3. **Ortalama seyahat süresi (`avg_travel_time_s`):** `tripinfo.xml` içindeki `duration` değerlerinin ortalaması (`sn`).
4. **Throughput (`throughput_veh_per_h`):** `summary.xml` son adımındaki varış yapan araç (`arrived`) sayısının saatlik akışa ölçeklenmiş değeri (`arrived × 3600 / 1800`, `araç/saat`).
5. **Ortalama hız (`avg_speed_mps`):** Tamamlanan her yolculuk için `routeLength / duration` oranının ortalaması (`m/s`).
6. **Ortalama duruş sayısı (`avg_stops`):** `tripinfo.xml` içindeki `waitingCount` değerlerinin araç başına ortalaması.

Trafik başarım metriklerine ek olarak büyük veri hattının gerçek zamanlılık başarımı iki gecikme göstergesiyle izlenir:
- **İşleme gecikmesi (her iki modda):** ClickHouse’a varış zamanı − `min_produced_at` (`ms`).
- **Uçtan uca kontrol gecikmesi (`adaptive` modda):** `signal.events` içindeki `end_to_end_ms = applied_at − source_produced_at` (`ms`).
