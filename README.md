# YazLab1-Proje2
Kocaeli Üniversitesi YazLab1 Dersi İkinci Projesi: Büyük Veri Uygulamaları • Gerçek Zamanlı Trafik Projesi

## Deney koşuları (`simulation/experiments.py`)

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

### Yerel `.venv` ile çevrimdışı deneme

```powershell
.\.venv\Scripts\python.exe simulation\experiments.py --scenarios S1 --speed-factor 0 --no-kafka
```
