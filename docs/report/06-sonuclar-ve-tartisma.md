# 6. Sonuçlar ve Tartışma

Bu bölümdeki bütün sayılar `docs/report/figures/` klasöründeki tablolardan gelir. Tablolar
`analysis/compare.py` ile `traffic_metrics_b18.csv`'den (SUMO çıktıları) ve ClickHouse'taki sistem
metriklerinden üretilmiştir; aynı komut aynı tabloları yeniden üretir (bkz. 5.6).

## 6.1 Deney düzeni

Deney matrisi ve adil karşılaştırma koşulları bölüm 4'tedir; kısaca:

- Üç senaryo (S1 normal, S2 ana yol talep artışı, S3 yan yol katılımı; bkz. bölüm 2.3) × iki mod
  (sabit, adaptif) × üç tohum (`1`, `2`, `3`) = `18` koşu.
- Her koşu `1800` simülasyon saniyesi, hız katsayısı `5`. Her senaryoda sabit ve adaptif koşu aynı
  tohumla aynı talebi alır; tek fark sinyal kontrolüdür.
- Bütün koşular canlı zincirden geçti: adaptif modda plan kararları Kafka → Spark → karar servisi
  yoluyla verildi, simülasyona geri uygulandı.
- Değerler üç tohumun ortalamasıdır; parantez içinde en küçük–en büyük değer verilir. Üç tohum,
  istatistiksel anlamlılık iddiası için azdır; farklar tohum aralıklarıyla birlikte okunmalıdır.

## 6.2 Trafik sonuçları

| Senaryo | Gösterge | Sabit | Adaptif | Değişim |
|---|---|---|---|---|
| S1 | Ortalama bekleme (sn) | 13,08 (11,13–16,96) | 13,08 (11,13–16,96) | %0,0 |
| S1 | Geçen araç (araç/sa) | 273,3 (270–276) | 273,3 (270–276) | %0,0 |
| S2 | Ortalama bekleme (sn) | 103,41 (101,70–105,33) | 76,74 (73,45–79,20) | −%25,8 |
| S2 | Ortalama kuyruk (araç) | 22,28 (22,11–22,44) | 18,22 (17,55–18,58) | −%18,2 |
| S2 | Geçen araç (araç/sa) | 553,3 (548–560) | 689,3 (684–698) | +%24,6 |
| S2 | Ortalama yolculuk (sn) | 300,31 (293,54–303,86) | 300,00 (291,68–304,91) | −%0,1 |
| S2 | Ortalama hız (m/sn) | 7,44 (7,27–7,59) | 6,90 (6,80–6,96) | −%7,3 |
| S3 | Ortalama bekleme (sn) | 85,97 (77,85–95,21) | 64,15 (45,67–95,30) | −%25,4 |
| S3 | Ortalama kuyruk (araç) | 15,84 (14,98–16,90) | 12,61 (10,03–16,83) | −%20,4 |
| S3 | Geçen araç (araç/sa) | 599,3 (574–614) | 683,3 (578–744) | +%14,0 |
| S3 | Ortalama yolculuk (sn) | 178,40 (173,23–185,89) | 156,83 (140,44–186,14) | −%12,1 |

Tam tablo (duruş sayısı ve S1'in bütün göstergeleri dahil): `figures/sonuclar.md`,
`figures/trafik_karsilastirma.csv`. Grafikler:

![Ortalama bekleme süresi](figures/trafik_bekleme_suresi.png)
![Geçen araç](figures/trafik_gecen_arac.png)
![Ortalama kuyruk](figures/trafik_kuyruk.png)
![Ortalama yolculuk süresi](figures/trafik_yolculuk_suresi.png)

## 6.3 Senaryo senaryo tartışma

### S1: adaptif kontrol devreye girmez

Sabit ve adaptif koşuların bütün göstergeleri birebir aynıdır. Bu bir hata değil, karar kuralının
sonucudur: karar servisi her pencereyi değerlendirdi ama hiçbir kavşakta "yüksek" yoğunluk art
arda iki pencere sürmedi; plan hiç değişmedi (plan değişimi `0`). Plan değişmeyince adaptif koşu
sabit koşuyla aynı simülasyondur. Normal trafikte gereksiz plan değişikliği yapmamak, kuralın
amaçlarından biridir (bkz. 3.4, `config/thresholds.yaml`).

S1'de de kısa süreli yoğunlaşmalar olur: tohum 2'de K1 dört kez (`[360, 420)`, `[1260, 1320)`,
`[1500, 1560)`, `[1680, 1740)` pencereleri; ör. ilkinde kuyruk `2,05` araç, bekleme `74,1` sn), tohum
3'te K2 bir kez (`[360, 420)`) "yüksek" sınıfına girer. Hiçbiri bir sonraki pencerede sürmediği için
iki ardışık pencere şartı sağlanmaz. Tek pencerelik bir kural bu kısa yoğunlaşmalarda planı
değiştirirdi; normal trafikte bu gereksiz bir değişikliktir.

### S2: daha çok araç geçiyor, bekleme düşüyor

Adaptif modda üç koşunun hepsinde üç kavşak da `anayol` planına geçti (komutlar `791–793`. ve
`910–913`. simülasyon saniyelerinde). Sonuçta ortalama bekleme %25,8, kuyruk %18,2 azaldı; saatte
geçen araç %24,6 arttı. Tohumlar arası aralıklar örtüşmüyor: her tohumda adaptif daha iyi.

Etkinin kaynağı planın kendisidir (bkz. 3.2). Döngü süresi her planda `90` sn'dir; `anayol` bu
sürenin büyük kısmını ana yola verir: K1'de ana yön yeşili `33 → 49` sn (dönüş fazı `6 → 8` sn), K2
ve K3'te `39 → 58` sn; karşılığında yan yön yeşili K1'de `33 → 15`, K2 ve K3'te `39 → 20` sn'ye
iner. Araç başına ortalama duruş da %6,0 azaldı (`6,69 → 6,29`), koşu sonunda ağa giremeyip bekleyen
araç `15,3`'ten `1,0`'a indi.

Ortalama yolculuk süresinin değişmemesi ve ortalama hızın düşmesi ilk bakışta çelişkili görünür.
Açıklama, bu ortalamaların yalnızca **yolculuğunu bitiren** araçlardan hesaplanmasıdır (SUMO
`tripinfo`):

| S2, üç tohum ortalaması | Sabit | Adaptif |
|---|---|---|
| Yolculuğunu bitiren araç | 276,7 | 344,7 |
| Koşu sonunda hâlâ ağda | 151,0 | 97,3 |
| Ağa hiç giremeyen | 15,3 | 1,0 |

Sabit modda ~`166` araç koşu bitince hâlâ yoldadır ya da ağa hiç girememiştir; bunların uzun
yolculukları ortalamaya girmez, bu yüzden sabit modun yolculuk süresi ve hızı iyimser görünür.
Adaptif modda yolculuğunu fazladan bitiren `68–69` araç (tohum başına) ortalama ~`600` sn yolda
kalmış, ~`2,5` m/sn ile ilerlemiş araçlardır; ortalamayı bunlar yukarı çeker.

Bu etkiyi ayırmak için **iki modda da yolculuğunu bitiren aynı araçlar** karşılaştırıldı (araç
kimliğiyle eşleştirme, SUMO `tripinfo.xml`; tohum başına ortalamaların ortalaması; kaynak
`figures/trafik_ayni_araclar.csv` ve `trafik_ayni_araclar_tohum.csv`, duruş sayısı dahil tam tablo
`figures/sonuclar.md`):

| Aynı araçlar | Araç (tohum başına) | Yolculuk (sn) | Bekleme (sn) | Hız (m/sn) |
|---|---|---|---|---|
| S2, sabit → adaptif | 276,3 | 300,5 → 224,2 (−%25,4) | 103,5 → 60,2 (−%41,8) | 7,44 → 7,98 (+%7,2) |
| S3, sabit → adaptif | 299,3 | 178,5 → 152,6 (−%14,5) | 86,0 → 62,7 (−%27,1) | 6,34 → 6,61 (+%4,4) |
| S3, yalnız tohum 2–3 | 305,5 | 174,7 → 136,1 (−%22,1) | 81,4 → 46,5 (−%42,8) | 6,33 → 6,75 (+%6,5) |

Aynı araçlar için adaptif kontrol yolculuğu kısaltır, beklemeyi azaltır ve hızı artırır; S2'deki
"yolculuk süresi değişmedi, hız düştü" görüntüsü, adaptif modun daha çok aracı yolculuğunu
bitirir hâle getirmesinden doğan bir ortalama yanılgısıdır. Bu yüzden karşılaştırmada geçen araç,
kuyruk ve aynı araçlar üzerinden yapılan ölçüm daha güvenilirdir.

### S3: iki tohumda büyük iyileşme, birinde etki yok

| S3 | Bekleme (sabit → adaptif) | Yolculuk | Geçen araç | Plan değişimi (sim sn) |
|---|---|---|---|---|
| Tohum 1 | 95,21 → 95,30 (+%0,1) | +%0,1 | +%0,7 | K2 `yanyol` @ 1751 |
| Tohum 2 | 77,85 → 45,67 (−%41,3) | −%18,9 | +%21,2 | K2 `yanyol` @ 792, K1 `anayol` @ 1630 |
| Tohum 3 | 84,83 → 51,49 (−%39,3) | −%18,3 | +%19,3 | K2 `yanyol` @ 793 |

Ortalamadaki geniş aralık (45,67–95,30 sn) tohum 1'den gelir. Bu tohumda K2'nin yoğunluğu "yüksek"
ile "orta" arasında gidip gelir: `[720, 780)` yüksek, `[780, 840)` orta (kuyruk `1,38 < 1,5`,
bekleme `20,0 < 46` sn), `[900, 960)` yine yüksek, ardından yine orta… Kural iki ardışık yüksek
pencere istediği için plan ancak `1751`. saniyede, koşunun sonunda değişir; etkisi görülmez.
Tohum 2 ve 3'te aynı plan `792–793`. saniyede devreye girer ve bekleme ~%40 düşer.

`yanyol` planı K2'de Bekçi Sokak'a giden yeşili `39 → 54` sn'ye çıkarır, ana yol yeşilini
`39 → 24` sn'ye indirir. Bekçi Sokak'ın kavşağa bağlanan şeridi (`213268474#1_0`) yalnızca `21,9` m
uzunluğundadır; üzerinde en fazla ~`3` araç durabilir, kuyruk bir önceki kenara taşar. Telemetri
yalnızca kavşağa bağlanan şeritleri ölçtüğü için K2'nin ortalama kuyruğu yan yoldaki birikimi tam
göstermez; tohum 1'deki `1,38–1,50` gibi eşiğe yakın kuyruk değerleri bu sınırla birlikte okunmalıdır. Karar
kuralındaki bekleme koşulu (`≥ 46` sn, kuyruk koşuluyla "veya") bu kısıtı kısmen telafi eder: taşan
kuyruk, şeritteki araçların beklemesini uzatır.

Ağa hiç giremeyen araç S3'te belirgindir (sabit: ortalama `101,3`; adaptif tohum 2–3: `36` ve `44`).
SUMO, giriş yolunda yer olmadığında aracı ağa sokmaz ve bekletir; adaptif plan kuyruğu azalttığı
ölçüde daha çok araç girebilir. S2'deki gibi, giremeyen araçlar ortalamalara girmediği için sabit
modun değerleri burada da iyimserdir; aynı araçlar üzerinden karşılaştırma yukarıdaki tablodadır.

## 6.4 Sistem başarımı ve kontrolün tepki süresi

Bölüm 5.7'deki ölçümler: 18 koşuda kayıp, tekrar ve reddedilen mesaj `0`; aktarım p50 `0,53` sn;
işleme p50 `15,0` sn; uçtan uca p50 `14,4` sn.

![Sistem gecikmesi](figures/sistem_gecikme.png)

Uçtan uca gecikmenin büyük kısmı ağ ya da işleme maliyeti değil, **pencere uzunluğudur**: `60` sn'lik
pencere ancak bittiğinde ve `5` sn'lik gecikme payı geçtiğinde değerlendirilebilir. Simülasyon
zamanıyla bir plan, kararın dayandığı pencerenin başından ~`72` sn sonra uygulanır. Karar kuralı iki
ardışık yüksek pencere istediği için, tıkanıklığın başlamasından plan değişikliğine kadar en az ~`2`
dakikalık simülasyon süresi geçer. Bu bir ödünleşimdir:

- Kısa pencere ya da tek pencerelik kural daha hızlı tepki verir ama S1'deki gibi kısa dalgalanmalarda
  gereksiz plan değişikliğine yol açabilir.
- Uzun pencere ve iki ardışık pencere şartı gereksiz değişikliği önler, ama S3 tohum 1'deki gibi
  dalgalanan yoğunlukta kontrolü geciktirir. "Son üç pencerenin ikisi yüksek" gibi bir kural bu
  durumda devreye girerdi; bu, ileride denenebilecek bir iyileştirmedir.

## 6.5 Tekrarlanabilirlik

Aynı senaryo ve tohumlar daha önce veri hattı olmadan da koşulmuştu (ön doğrulama: hız sınırı yok,
Kafka ve Spark devrede değil, karar kuralı pencerelere doğrudan uygulanıyor). Bu rapordaki sonuçlar
yalnızca bütün zincirden geçen `_b18` koşularından gelir; ön koşular karşılaştırma için kullanıldı:

- **Sabit koşular (9/9):** bütün trafik göstergeleri birebir aynıdır. SUMO aynı tohumla aynı sonucu
  verir; veri hattının çalışması simülasyonu değiştirmez.
- **Adaptif koşular:** 6'sı aynı, 3'ü farklıdır. İki neden vardır:
  - *Komutun uygulanma anı* (`s2_adaptive_1`, `s2_adaptive_2`): ön koşuda plan pencere biter bitmez
    (`780`. sn) uygulandı; gerçek hatta uçtan uca gecikme yüzünden `791–792`. sn'de. Bekleme farkı
    küçüktür (75,1 / 75,8 yerine 73,5 / 79,2 sn).
  - *Pencere sınırı* (`s3_adaptive_1`): ön koşuda pencereler `1–60, 61–120, …`, Spark'ta `[0, 60),
    [60, 120), …` saniyeleridir. K2'nin kuyruğu eşiğin (`1,5`) hemen yanında olduğu için bir saniyelik
    kayma sınıfı değiştirir: `1321–1380` penceresinde ortalama `1,500` (yüksek), `[1320, 1380)`
    penceresinde `1,45` (orta). Ön koşuda plan `1380`. sn'de, gerçek hatta `1751`. sn'de değişti;
    bekleme 81,2 yerine 95,3 sn oldu.

İkinci örnek, kuralın eşiğe yakın yoğunlukta ne kadar duyarlı olduğunu da gösterir: tek saniyelik
pencere kayması plan değişikliğini yaklaşık altı dakika erteleyebilir.

## 6.6 Sınırlar

- Üç tohum; farklar aralıklarla birlikte verildi, anlamlılık testi yapılmadı.
- Eşikler ve plan seçim kuralı, sonuçların ölçüldüğü tohumlarla (`1`–`3`) ayarlandı (bkz. 3. bölüm,
  `docs/threshold-tuning.md`). Ayarda kullanılmamış tohumlarla ayrıca denenmedi; başka tohumlarda
  iyileşme daha küçük olabilir.
- Karşılaştırmanın referansı olan sabit plan (`normal`), ana yön ile yan yöne eşit yeşil verir (K1'de
  `33`/`33`, K2 ve K3'te `39`/`39` sn). Talebe göre ayarlanmış bir sabit planla karşılaştırma
  yapılmadı; böyle bir plana göre fark daha küçük olabilir.
- `~15` kayıt/sn, sistemin kapasitesi değil simülasyonun ürettiği hızdır; daha yüksek yük denenmedi.
- Tek düğümlü Kafka, topic başına tek bölüm: yerel kurulum içindir; yatay ölçekleme denenmedi.
- Hız katsayısı `5`: 18 koşu gerçek zamanda (katsayı `1`) ~`9` saat sürerdi, katsayı `5` ile her
  koşu ~`6` dakika, matris ~`2` saat sürdü. Gerçek zamanda pencere bekleme süresi ve dolayısıyla
  uçtan uca gecikme ~`5` katına çıkar (~`67` sn); simülasyon zamanıyla tepki süresi neredeyse aynı
  kalır, çünkü Kafka ve işleme süresi (~`1–3` gerçek sn) simülasyon saniyesi olarak `5` kat küçülür.
- Telemetri yalnızca kavşağa bağlanan şeritleri kapsar; K2'nin kısa yan yol şeridinden taşan kuyruk
  ölçülmez (bkz. S3).
- Koşunun son tam penceresi sonraki kayıt gelmediği için `30` sn'lik süre aşımıyla kapanır (işleme
  gecikmesi `45–47` sn). Tek kayıtlı `[1800, 1860)` penceresi karar servisine de ulaşır; `_b18`
  koşularında bu yüzden bir koşuda simülasyon bittikten sonra uygulanmayan bir komut üretildi. Karar
  servisi artık beklenen kaydın yarısından azını taşıyan pencereleri değerlendirmez; sonuçlar etkilenmedi.
- Ana tablodaki bekleme, yolculuk süresi ve hız yalnızca yolculuğunu bitiren araçlar üzerinden
  hesaplanır; bu, sabit modu iyimser gösterir. Aynı araçlar üzerinden karşılaştırma S2 tartışmasında.
