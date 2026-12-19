# Sonuçlar

Kaynak: `traffic_metrics_b18.csv` (18 koşu), koşu deseni `_b18$`.

## Trafik: sabit ve adaptif kontrol

Değerler senaryo × mod için tohumların ortalamasıdır (parantez içinde en küçük–en büyük). Değişim, adaptifin sabite göre yüzde farkıdır; iyileşme, sütunun iyi yönüne göre işaretlidir (bekleme, yolculuk, kuyruk ve duruşta azalış; geçen araç ve hızda artış iyidir).

### S1

| Gösterge | Sabit | Adaptif | Değişim | İyileşme |
|---|---|---|---|---|
| Ortalama bekleme süresi (sn) | 13,08 (11,13–16,96), n=3 | 13,08 (11,13–16,96), n=3 | %0,0 | %0,0 |
| Ortalama yolculuk süresi (sn) | 78,58 (75,82–83,79), n=3 | 78,58 (75,82–83,79), n=3 | %0,0 | %0,0 |
| Ortalama kuyruk (araç) | 1,02 (0,87–1,31), n=3 | 1,02 (0,87–1,31), n=3 | %0,0 | %0,0 |
| Araç başına ortalama duruş (adet) | 0,55 (0,50–0,64), n=3 | 0,55 (0,50–0,64), n=3 | %0,0 | %0,0 |
| Geçen araç (araç/sa) | 273,33 (270,00–276,00), n=3 | 273,33 (270,00–276,00), n=3 | %0,0 | %0,0 |
| Ortalama hız (m/sn) | 11,41 (11,08–11,79), n=3 | 11,41 (11,08–11,79), n=3 | %0,0 | %0,0 |

### S2

| Gösterge | Sabit | Adaptif | Değişim | İyileşme |
|---|---|---|---|---|
| Ortalama bekleme süresi (sn) | 103,41 (101,70–105,33), n=3 | 76,74 (73,45–79,20), n=3 | −%25,8 | +%25,8 |
| Ortalama yolculuk süresi (sn) | 300,31 (293,54–303,86), n=3 | 300,00 (291,68–304,91), n=3 | −%0,1 | +%0,1 |
| Ortalama kuyruk (araç) | 22,28 (22,11–22,44), n=3 | 18,22 (17,55–18,58), n=3 | −%18,2 | +%18,2 |
| Araç başına ortalama duruş (adet) | 6,69 (6,26–7,09), n=3 | 6,29 (5,79–6,62), n=3 | −%6,0 | +%6,0 |
| Geçen araç (araç/sa) | 553,33 (548,00–560,00), n=3 | 689,33 (684,00–698,00), n=3 | +%24,6 | +%24,6 |
| Ortalama hız (m/sn) | 7,44 (7,27–7,59), n=3 | 6,90 (6,80–6,96), n=3 | −%7,3 | −%7,3 |

### S3

| Gösterge | Sabit | Adaptif | Değişim | İyileşme |
|---|---|---|---|---|
| Ortalama bekleme süresi (sn) | 85,97 (77,85–95,21), n=3 | 64,15 (45,67–95,30), n=3 | −%25,4 | +%25,4 |
| Ortalama yolculuk süresi (sn) | 178,40 (173,23–185,89), n=3 | 156,83 (140,44–186,14), n=3 | −%12,1 | +%12,1 |
| Ortalama kuyruk (araç) | 15,84 (14,98–16,90), n=3 | 12,61 (10,03–16,83), n=3 | −%20,4 | +%20,4 |
| Araç başına ortalama duruş (adet) | 2,55 (2,46–2,68), n=3 | 2,40 (2,30–2,52), n=3 | −%6,2 | +%6,2 |
| Geçen araç (araç/sa) | 599,33 (574,00–614,00), n=3 | 683,33 (578,00–744,00), n=3 | +%14,0 | +%14,0 |
| Ortalama hız (m/sn) | 6,34 (6,15–6,52), n=3 | 6,20 (6,02–6,31), n=3 | −%2,1 | −%2,1 |


## Sistem metrikleri

Mod başına, seçilen bütün koşuların ölçümleri üzerinden (ms; p50 ortanca, p95 yüzde 95'lik dilim).

| Mod | Koşu | Kayıt/sn | Aktarım p50 / p95 | İşleme p50 / p95 | Plan değişimi | Uçtan uca p50 / p95 |
|---|---|---|---|---|---|---|
| Adaptif | 9 | 14,96 | 532 / 993 | 14.958 / 16.044 | 13 | 14.430 / 14.642 |
| Sabit | 9 | 14,95 | 532 / 995 | 15.140 / 16.201 | 0 | yok / yok |

**Süreklilik (seçilen koşuların toplamı):**

| Eksik seq | Tekrar seq | Kaydı olmayan sim sn | Gelmeyen pencere | Tekrar gelen pencere | İç eksik pencere |
|---|---|---|---|---|---|
| 0 | 0 | 0 | 0 | 0 | 0 |

**Reddedilen mesaj (seçilen koşular):** 0
