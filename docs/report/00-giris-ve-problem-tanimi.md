# Giriş: Problem Tanımı ve Amaç

## Problem

Sabit zamanlı trafik sinyalleri, önceden hesaplanmış yeşil süreleriyle döngüsel çalışır. Talep gün
içinde ya da bir olay nedeniyle değiştiğinde (ana yolda yoğunluk artışı, yan yoldan beklenmedik
katılım) plan buna uymaz: bir yönde kuyruk büyürken diğer yön boşa yeşil alır. Bağlantılı
kavşaklarda bu etki birinden ötekine taşınır.

Bu projede ele alınan problem, birbirini etkileyen kavşaklardan gelen akış verisinin **yakın gerçek
zamanlı** analiz edilmesi ve yoğunluk belirli eşikleri aştığında uygun sinyal planının **otomatik**
seçilmesidir.

## Amaç

- Makine öğrenmesi ya da pekiştirmeli öğrenme kullanmadan, ölçülebilir trafik göstergelerine
  (kuyruk, bekleme) dayanan **eşik tabanlı** bir kontrol mekanizması geliştirmek.
- Bu mekanizmayı sabit zamanlı kontrolle aynı yol ağı ve aynı talep altında karşılaştırmak; trafik
  performansına ve sistem gecikmesine etkisini deneysel olarak ölçmek.
- Veriyi alan, işleyen, karara dönüştüren ve kararı simülasyona geri besleyen bütün zinciri gerçek
  büyük veri araçlarıyla (Kafka, Spark Structured Streaming, ClickHouse, Grafana), yeniden
  üretilebilir biçimde kurmak.

## Kapsam ve tasarım kısıtları

- Gerçek bir konumdan (Pendik, İstanbul) alınmış, birbirini etkileyen üç sinyalize kavşak (K1, K2,
  K3), SUMO ile simüle edilir (bölüm 1).
- Üç senaryo: normal talep, ana yolda talep artışı, yan yoldan katılım (bölüm 2.3).
- **Analiz ve kontrol ayrıdır:** Spark yalnızca pencere göstergesi hesaplar; plan kararını ayrı bir
  karar servisi verir, kararı simülasyona koşucu uygular (bölüm 3 ve 5).
- Servisler yalnızca Kafka topic'leri üzerinden konuşur; topic adları, eşikler ve senaryo ayarları
  koda gömülmez, ayar dosyalarından okunur. Bütün sistem tek Docker Compose komutuyla başlar.

## Başarı ölçütleri

| Tür | Göstergeler |
|---|---|
| Trafik | Ortalama bekleme süresi, ortalama yolculuk süresi, kuyruk uzunluğu, geçen araç sayısı, ortalama hız, duruş sayısı |
| Sistem | Uçtan uca gecikme, işlenen kayıt/saniye, veri akışının sürekliliği |
| Karşılaştırma | Sabit zamanlı ve adaptif kontrol arasındaki yüzde değişim |

## Raporun yapısı

| Bölüm | İçerik |
|---|---|
| 1 | Seçilen gerçek konum ve SUMO yol ağı |
| 2 | Veri ve senaryo hazırlama |
| 3 | Eşik mantığı ve sinyal kontrol kuralları |
| 4 | Deneysel tasarım |
| 5 | Yazılım mimarisi, veri hattı ve izleme |
| 6 | Sonuçlar ve tartışma |
