# YazLab1-Proje2

Kocaeli Üniversitesi YazLab1 Dersi İkinci Projesi: Büyük Veri Uygulamaları • Gerçek Zamanlı Trafik Projesi

Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi. Gerçek bir yol ağındaki
en az üç bağlantılı sinyalize kavşak SUMO ile simüle edilir. Kavşak verisi TraCI ile okunup Kafka'ya
aktarılır, Spark Structured Streaming ile pencere tabanlı işlenir, ClickHouse'ta saklanır ve Grafana'da
izlenir. Ayrı bir karar servisi eşik kurallarına göre sinyal planını seçer. Sabit zamanlı ve eşik tabanlı
adaptif kontrol aynı senaryolarda karşılaştırılır.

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
| `docs/` | Rapor, mimari çizimi ve örnek veriler |

## Kurulum

Hazırlanıyor.

## Çalıştırma

Hazırlanıyor.

## Deneyler

Hazırlanıyor.
