# 5. Sonuçlar (Trafik Tarafı) ve Tartışma

> **Not:** Bu taslaktaki sayısal trafik tablosu ve yüzde karşılaştırmaları `analysis/data/traffic_metrics.csv` (`18` koşu, `0` teleport) üzerinden üretilmiştir. B’nin tam Docker Compose + Spark + ClickHouse (`b18`) koşularından elde edilen sistem/işleme gecikmesi tabloları ile Grafana/analiz grafikleri ortak birleştirmede bu bölüme eklenecektir.

## 5.1 Senaryolara göre trafik metriklerinin karşılaştırması

Tablo, `S1`, `S2` ve `S3` senaryolarında `1–3` tohumlarının ortalamasını (`fixed` ve `adaptive`) ve adaptif kontrolün sabit zamanlı referansa göre yüzde değişimini göstermektedir:

| Senaryo | Mod | Varan Araç (`arrived`) | Girişte Bekleyen (`waiting_at_end`) | Throughput (`araç/saat`) | Ort. Kuyruk (`araç`) | Maks. Kuyruk (`araç`) | Ort. Bekleme (`sn`) | Ort. Seyahat (`sn`) | Ort. Duruş | Ort. Hız (`m/s`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **S1** *(Normal)* | `fixed` | `136,7` | `0,0` | `273,3` | `1,02` | `5,3` | `13,08` | `78,58` | `0,55` | `11,41` |
| **S1** *(Normal)* | `adaptive` | `136,7` | `0,0` | `273,3` | `1,02` | `5,3` | `13,08` | `78,58` | `0,55` | `11,41` |
| **S1 Fark** | `%` | `%0,0` | `—` | `%0,0` | `%0,0` | `%0,0` | `%0,0` | `%0,0` | `%0,0` | `%0,0` |
| **S2** *(Ana Yol)* | `fixed` | `276,7` | `15,3` | `553,3` | `22,28` | `73,0` | `103,41` | `300,31` | `6,69` | `7,44` |
| **S2** *(Ana Yol)* | `adaptive` | `344,7` | `1,0` | `689,3` | `17,93` | `66,0` | `76,17` | `300,61` | `6,13` | `6,88` |
| **S2 Fark** | `%` | **`+%24,58`** | **`-%93,48`** | **`+%24,58`** | **`-%19,51`** | **`-%9,59`** | **`-%26,34`** | `+%0,10` | **`-%8,34`** | `-%7,48` |
| **S3** *(Yan Yol)* | `fixed` | `299,7` | `101,3` | `599,3` | `15,84` | `42,7` | `85,97` | `178,40` | `2,55` | `6,34` |
| **S3** *(Yan Yol)* | `adaptive` | `348,7` | `58,0` | `697,3` | `11,90` | `40,0` | `59,45` | `152,86` | `2,41` | `6,16` |
| **S3 Fark** | `%` | **`+%16,35`** | **`-%42,76`** | **`+%16,35`** | **`-%24,91`** | **`-%6,25`** | **`-%30,84`** | **`-%14,31`** | **`-%5,63`** | `-%2,77` |

### S1 (Normal trafik) yorumu
- `S1` senaryosunda `fixed` ve `adaptive` modların tüm metrikleri bire bir aynıdır (`ort. bekleme = 13,08 sn`, `throughput = 273,3 araç/saat`, `ort. kuyruk = 1,02 araç`).
- **Nedeni:** Normal akışta `K1`–`K3` kavşakları genellikle `low`/`medium` düzeyinde kalır; tohum `2` `K1`’de görülen tek pencerelik geçici sıçrama ise `consecutive_high_windows = 2` şartını sağlamadığı için adaptif kontrol devreye girmez (`0` gereksiz plan değişimi). Sistemin sakin trafikte sabit planı bozmaması hedeflenen davranıştır.

### S2 (Ana yol koridor yoğunlaşması) yorumu
- **İyileşen metrikler:** `anayol` planının devreye girmesiyle doğu yönündeki ana akışa daha uzun yeşil süre (`K1`: `33+6 sn → 49+8 sn`, `K2/K3`: `39 sn → 58 sn`) verilmiştir. Bunun sonucunda ortalama bekleme süresi **`%26,34`** azalmış (`103,41 → 76,17 sn`), ortalama kuyruk **`%19,51`** düşmüş (`22,28 → 17,93 araç`), saatlik throughput **`%24,58`** artmış (`553,3 → 689,3 araç/saat`) ve koşu sonunda giriş bekleyen araç birikimi `15,3`’ten `1,0`’a (**`-%93,48`**) inmiştir. Ortalama duruş sayısı da **`%8,34`** azalmıştır.
- **Sabit kalan / hafif düşen metrikler:** Ortalama seyahat süresi neredeyse aynı kalırken (`300,31 → 300,61 sn`, `+%0,10`) ortalama hız `7,44 → 6,88 m/s` (**`-%7,48`**) düzeyine gerilemiştir. Bunun iki nedeni vardır:
  1. `anayol` planı yan yol yeşilini kısalttığı (`33/39 sn → 15/20 sn`) için yan yoldan katılan araçların yolculuk hızı biraz düşer.
  2. `fixed` modda `1800 sn` sonunda varış yapamayan pek çok yoğunluk aracı `tripinfo` ortalamasına hiç giremezken (`276,7` varış), `adaptive` mod kuyruğu eritip `68` adet daha fazla aracın (`344,7` varış) uzun yoğunluk yolculuğunu tamamlamasını sağlamıştır.

### S3 (Bekçi Sokak yerel yan yol katılımı) yorumu
- **İyileşen metrikler:** `K2` kavşağında `yanyol` planına geçişle Bekçi Sokak yeşil süresi `39 sn`’den `54 sn`’ye çıkarılmıştır. Ortalama bekleme süresi **`%30,84`** azalmış (`85,97 → 59,45 sn`), ortalama seyahat süresi **`%14,31`** kısalmış (`178,40 → 152,86 sn`), ortalama kuyruk **`%24,91`** düşmüş (`15,84 → 11,90 araç`), throughput **`%16,35`** yükselmiş (`599,3 → 697,3 araç/saat`) ve girişte bekleyen araç kuyruğu **`%42,76`** azalmıştır (`101,3 → 58,0 araç`).
- **Hafif düşen metrik:** Ortalama hız `6,34 → 6,16 m/s` (**`-%2,77`**) değişim göstermiştir; yan yola verilen öncelik sırasında `K2` ana yol yeşilinin `39 sn → 24 sn` bandına inmesi ve sabit modda ağ dışında bekleyen `+49` ek aracın varış ortalamasına katılması bu küçük düşüşü açıklar.

### Sistem ve gecikme gözlemleri *(B ile ortaklaştırılacak)*
- Canlı Docker Compose + Spark + ClickHouse (`b18`) koşularının sistem işleme gecikmesi (`ClickHouse varış − min_produced_at`) ve adaptif mod `end_to_end_ms` istatistikleri ile Grafana görselleri B’nin `b18` tablosuyla birlikte bu alt bölüme işlenecektir.

---

## 5.2 Tartışma, Kısıtlar ve Tasarım Etkileri

1. **Eşik seçimi ve pencere sınırı duyarlılığı:**
   - `consecutive_high_windows = 2` ve `high = (1.5 araç, 46.0 sn)` seçimi `S1`’deki yanlış alarmları sıfırlarken, sınır değerine çok yakın durumlarda tepki süresini etkileyebilmektedir. Örneğin `S3` tohum `1`’de `K2` kavşağı `[1260, 1320)` penceresinde `2,22` araç (`high`) üretmesine karşın `[1320, 1380)` Spark penceresinde `avg_queue = 1,45 < 1,5` ve `avg_waiting = 21,35 sn < 46,0` ile `medium` kaldığından, canlı Spark hattında (`b18`) ardışık iki `high` koşulu `[1620, 1740)` pencerelerinde oluşmuş ve komut `sim = 1751 sn`’de gelmiştir; 1-tabanlı ön doğrulama koşusunda ise aynı pencere sınırda `1,50` ölçülerek `t = 1380 sn`’de tetiklenmiştir. Bu gözlem, sabit eşiklerin sınır komşuluğunda pencere hizalamasına duyarlı olduğunu göstermektedir.
2. **Kısa yan yol geometrisi kısıtı (`21,89 m`):**
   - `K2`’nin Bekçi Sokak yaklaşım şeridi (`213268474#1_0`) kısa olduğu için şerit üstü kuyruk fiziksel olarak en fazla `3` araçta sınırlanmakta, taşma bir üst besleyici kenarlara yayılmaktadır. `classify_density` içindeki `OR` kuralı (`avg_waiting >= 46.0 sn`) bu kısıtı büyük ölçüde yakalasa da, üst kenarların telemetri kapsamına alınmaması yerel birikimin daha erken algılanmasını sınırlayan bir faktördür.
3. **Sabit `90 sn` çevrim ve üç hazır plan kısıtı:**
   - Kontrol servisi fazları saniye bazında uzatmak yerine önceden tanımlı üç statik plan (`normal`, `anayol`, `yanyol`) arasında geçiş yapar ve değişimler arasında `min_control_interval_seconds = 180 sn` bekler. Bu tasarım sinyal kararlılığını ve sarı/tahliye güvenliğini garanti ederken, ani talep bitiminde `normal` plana dönüşü en az iki tam çevrim geciktirebilmektedir.
4. **Hız katsayısının (`speed_factor = 5`) etkisi:**
   - `speed_factor = 5` sayesinde `18` koşuluk deney matrisinin çalışma süresi ~`9` saatten ~`2` saate indirilmiş ve `1800 sn` koşu ~`6` dakikada tamamlanabilmiştir. Bunun karşılığında gerçek zamanlı Spark `60 sn` pencere kapanışı ve Kafka/karar iletiminin duvar saati gecikmesi simülasyon zamanına `~11–13 sn` gecikme olarak yansımaktadır (`b18` canlı hattında `S2` komutlarının `t = 780` sınırından sonra `sim 791–793` aralığında uygulanması). Gerçek zamanlı (`speed_factor = 1`) çalışmada aynı duvar saati gecikmesi simülasyon saniyesi cinsinden `5` kat daha küçük görünür.
5. **Kısmi bitiş penceresi ve tamamlanan yolculuk yanlılığı:**
   - `b18` canlı koşularında `sim_time = 1800.0` tekil kaydının `[1800, 1860)` penceresine tek başına (`record_count = 1`) düşerek koşu bitiminde sahipsiz toparlanma komutu üretebildiği saptanmış ve `min_window_record_fraction = 0.5` korumasıyla giderilmiştir. Ayrıca `tripinfo.xml` tabanlı bekleme/seyahat ortalamaları yalnızca `1800 sn` bitmeden varış yapan araçları içerdiğinden, adaptif kontrol başarımının `throughput` ve `waiting_at_end` ile birlikte yorumlanması önem taşımaktadır.
