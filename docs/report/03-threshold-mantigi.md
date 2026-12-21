# 3. Threshold (Eşik) Mantığı ve Sinyal Kontrol Kuralları

## 3.1 Katman ayrımı ve kontrol mimarisi

Proje mimarisinde veri analizi ve trafik kontrolü birbirinden kesin biçimde ayrılmıştır (PDF Madde 4):

- **Apache Spark** yalnızca `traffic.raw` akışından `60` saniyelik simülasyon zamanı pencerelerinde kavşak ortalamalarını hesaplayıp `traffic.metrics` topic’ine yazar; herhangi bir yoğunluk sınıfı veya sinyal kararı üretmez.
- **Karar servisi (`decision/service.py`)** `traffic.metrics` topic’ini tüketir, `config/thresholds.yaml` kurallarına göre kavşak yoğunluğunu sınıflandırır ve gerektiğinde `signal.commands` topic’ine plan değişikliği komutu yazar.
- **Simülasyon koşucusu (`simulation/runner.py`)** SUMO ile tek TraCI bağlantısını tutan bileşendir; `signal.commands` mesajlarını simülasyonu bloklamadan okuyup `traci.trafficlight.setProgram()` ile uygular ve her uygulamayı `signal.events` topic’ine yazar.

## 3.2 Sinyal planları (`simulation/net/plans.add.xml`)

Her üç sinyalize kavşak (`K1`, `K2`, `K3`) için `normal`, `anayol` ve `yanyol` olmak üzere üç statik plan tanımlanmıştır. Tüm planlar `netconvert` çıktısındaki faz sırasını, sinyal durum dizgilerini (`state`), `6` saniyelik sarı/tahliye aralıklarını ve `90` saniyelik toplam çevrim süresini korur; yalnızca yeşil faz süreleri değişir:

| Kavşak | Plan | Ana Yol Yeşil (sn) | Yan Yol Yeşil (sn) | Tahliye / Sarı (sn) | Çevrim (sn) |
|---|---|---:|---:|---:|---:|
| **K1** | `normal` *(varsayılan)* | `33 + 6` | `33` | `6 + 6 + 6` | `90` |
| **K1** | `anayol` | `49 + 8` | `15` | `6 + 6 + 6` | `90` |
| **K1** | `yanyol` | `18 + 6` | `48` | `6 + 6 + 6` | `90` |
| **K2 / K3** | `normal` *(varsayılan)* | `39` | `39` | `6 + 6` | `90` |
| **K2 / K3** | `anayol` | `58` | `20` | `6 + 6` | `90` |
| **K2 / K3** | `yanyol` | `24` | `54` | `6 + 6` | `90` |

## 3.3 Yoğunluk sınıflandırması ve seçilen eşik değerleri

`decision/service.py` içindeki `classify_density` fonksiyonu her `60` saniyelik pencerenin `avg_queue` (araç) ve `avg_waiting` (saniye) değerlerini yüksekten düşüğe doğru **VEYA (`OR`)** koşuluyla sınıflandırır (`config/thresholds.yaml`):

| Düzey | Koşul (`avg_queue` veya `avg_waiting`) | Amaç |
|---|---|---|
| **`high`** | `avg_queue >= 1.5` **veya** `avg_waiting >= 46.0` | Plan değişikliği gerektiren yoğunlaşma |
| **`medium`** | `avg_queue >= 0.8` **veya** `avg_waiting >= 18.0` | Normal üstü ama müdahale eşiği altı trafik |
| **`low`** | Diğer tüm durumlar | Akıcı trafik |

**`OR` kuralının ve eşik değerlerinin gerekçesi:**
- Koridor üzerindeki ana yol yaklaşımı birden çok uzun şeritten oluştuğu için tıkanmada `avg_queue` (`4.9–14.6` araç) belirgin biçimde yükselir. Buna karşılık `S3` senaryosundaki Bekçi Sokak (`213268474#1_0`) yalnızca `21.89 m` uzunluğunda tek şerit olduğundan `K2` kavşağında şerit üstü `avg_queue` yaklaşık `1.5–2.4` bandında sınırlı kalırken `avg_waiting` değeri `48–57 sn` düzeyine çıkar. `OR` kuralı hem ana yol kuyruklanmalarını hem de kısa yan yol sıkışmalarını yakalayabilmektedir.
- `S1` normal senaryosunun 3 tohumundaki ölçümlerde (`normal` plan altında) tohum 1 en fazla `(1.40, 45.0 sn)`, tohum 3 ise `K1`’de `(1.32, 43.0 sn)` ve `K2`’de `(1.60, 30.2 sn)` değerlerini görmüş; tohum 2 `K1`’de tek pencerelik izole bir sıçrama (`2.72` araç, `73.3 sn`) ürettikten hemen sonra `(1.45, 38.3 sn)` düzeyine düşmüştür. Bu nedenle `high` eşiği `(1.5, 46.0)` olarak seçilip ardışık pencere şartıyla birleştirilmiştir.

## 3.4 Karar kuralları: ardışık pencere, hysteresis ve minimum aralık

`DecisionEngine` her `(run_id, junction_id)` çifti için ayrı durum (`JunctionState`) tutar ve yalnızca `enabled_modes: [adaptive]` içinde komut üretir (`fixed` modda komut üretilmez):

1. **Ardışık yüksek pencere (`consecutive_high_windows = 2`):**
   Kavşak `normal` plandayken `high` düzeyi art arda `2` pencerede (`120 sn`) sürerse plan değişikliği tetiklenir. Bu kural sayesinde `S1` tohum 2’deki tek pencerelik sıçrama filtrelenir ve tüm `S1` adaptif koşularında (`s1_adaptive_1..3`) `0` gereksiz plan değişimi gerçekleşir.
2. **Plan seçimi (`_select_high_plan`):**
   Değişim tetiklendiğinde penceredeki `avg_queue >= 3.5` (`mainline_avg_queue_min`) ise **veya** aynı `run_id` içinde o anda `last_level == "high"` olan kavşak sayısı `>= 2` (`mainline_min_high_junctions`) ise koridor yönlü **`anayol`** planı seçilir; aksi durumda tek kavşaktaki yan yol tıkanması için **`yanyol`** planı seçilir.
   - `S2` koşularında `K1`–`K3` yüksek kuyruklarla `anayol` planına geçer.
   - `S3` koşularında `K2` yan yol yoğunlaşması nedeniyle `yanyol` planına geçerken, diğer kavşaklar kendi eşik durumuna göre bağımsız kalır (tohum 2’de `K2` tahliyesi sonrasında `K1` de eşiği aşınca `anayol` planına geçmektedir).
3. **Hysteresis (`return_to_normal`):**
   `anayol` veya `yanyol` planından tekrar `normal` plana dönmek için yükseltme eşiklerinin altında ayrı dönüş sınırları uygulanır:
   - `avg_queue <= 0.7` **VE (`AND`)** `avg_waiting <= 15.0 sn` koşulu
   - art arda `2` pencerede (`consecutive_recovery_windows = 2`) sağlanmalıdır.
   Yükseltme (`>= 1.5` veya `>= 46.0`) ile dönüş (`<= 0.7` ve `<= 15.0`) arasındaki bu ölü bant, eşik sınırında planların art arda ileri-geri gidip gelmesini (salınım) önler.
4. **Minimum kontrol aralığı (`min_control_interval_seconds = 180`):**
   Bir kavşakta plan değiştirildikten sonra simülasyon zamanında (`window_end - last_change_sim_time`) en az `180` saniye (`2` tam `90` saniyelik sinyal çevrimi) dolmadan yeni bir komut üretilmez. Böylece kısa süreli geçici dalgalanmalarda arka arkaya sinyal kesintisi yaşanması engellenir.
5. **Kısmi ve mükerrer pencere koruması (`min_window_record_fraction = 0.5` ve pencere tekilleştirme):**
   Koşu sonunda `sim_time = 1800.0` kaydı `[1800, 1860)` penceresine tek başına (`record_count = 1`) düşebilmektedir. Beklenen örnek sayısının yarısından az kayıt içeren eksik pencereler (`record_count < 30`) değerlendirme dışı bırakılarak koşu bitiminde sahipsiz komut üretilmesi engellenir. Ayrıca her `(run_id, junction_id)` için işlenen `(window_start, window_end)` aralıkları izlenerek aynı pencerenin ikinci kez gelmesi durumunda ardışık sayaçların (`high_streak`, `recovery_streak`) çift sayılması önlenir; arada eksik pencere boşluğu varsa ardışıklık sayacı sıfırlanır.
6. **Gecikme zinciri (`source_produced_at`):**
   Komut üretilirken Spark penceresindeki en eski ham kaydın `min_produced_at` damgası komuta `source_produced_at` olarak yazılır; koşucu planı uyguladığında `applied_at - source_produced_at` farkını `end_to_end_ms` olarak `signal.events` topic’ine kaydeder.
