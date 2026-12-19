-- Sistem metrikleri: akış hızı, süreklilik ve gecikme, koşu başına ve mod başına.
--
-- Hangi koşuların hesaplanacağı düzenli ifadeyle verilir (değer SQL metnine yazılmaz, parametredir):
--   --param_runs='^s[123]_(fixed|adaptive)_[0-9]+'   (18 deney koşusu; --run-tag ekli olanlar dahil)
--   --param_runs='^s2_'                              (yalnız S2)
-- Çalıştırma: README > Deneyler > Sistem metrikleri.
--
-- Mod (fixed / adaptive) koşu kimliğinden okunur: senaryo_mod_tohum[_etiket].
-- Pencere uzunluğu window_end - window_start (simülasyon saniyesi); koşucu her simülasyon saniyesinde
-- kavşak başına bir kayıt yazar, yani tam bir pencerede uzunluk kadar kayıt olur. Koşunun ilk ve son
-- penceresi genelde kısmidir (sim_time 1..1800: ilk pencere 59, son pencere [1800,1860) 1 kayıt);
-- bunlar "kısmi" diye ayrı sayılır, iç pencerelerdeki eksik kayıt ise süreklilik hatasıdır.
--
-- Her sorgu ";" ile biter ve "-- [n]" satırıyla başlar; analiz betiği dosyayı bu satırlardan böler.


-- [1] Akış hızı: ham kayıtlar (traffic.raw → traffic_raw)
-- kayit_per_sn: koşu boyunca ClickHouse'a giren ham kayıt / gerçek saniye (ilk ve son üretim anı arası).
-- tamlik_yuzde: gelen kayıt / beklenen kayıt (kavşak sayısı × simülasyon saniyesi).
SELECT
    run_id,
    extract(run_id, '_(fixed|adaptive)_') AS mod,
    count() AS kayit,
    uniqExact(junction_id) AS kavsak,
    round((max(produced_at) - min(produced_at)) / 1000, 1) AS sure_sn,
    round(count() / nullIf((max(produced_at) - min(produced_at)) / 1000, 0), 2) AS kayit_per_sn,
    toUInt64(max(sim_time) - min(sim_time) + 1) AS sim_sn,
    round(100 * count() / nullIf(uniqExact(junction_id) * (max(sim_time) - min(sim_time) + 1), 0), 2) AS tamlik_yuzde
FROM traffic_raw
WHERE match(run_id, {runs:String})
GROUP BY run_id
ORDER BY run_id;


-- [2] Süreklilik: ham kayıtlar
-- seq koşu başına tek sayaçtır (bütün kavşaklar ortak). eksik_seq: aradaki boşluk sayısı,
-- tekrar_seq: aynı seq'in ikinci kez gelmesi ("en az bir kez" teslim), bos_seq: seq'siz kayıt.
-- eksik_sim_sn: kavşak başına ilk ve son simülasyon saniyesi arasında kaydı olmayan saniyelerin toplamı.
SELECT
    s.run_id AS run_id,
    s.mod AS mod,
    s.beklenen_seq AS beklenen_seq,
    s.eksik_seq AS eksik_seq,
    s.tekrar_seq AS tekrar_seq,
    s.bos_seq AS bos_seq,
    j.eksik_sim_sn AS eksik_sim_sn
FROM
(
    SELECT
        run_id,
        extract(run_id, '_(fixed|adaptive)_') AS mod,
        toInt64(max(seq) - min(seq) + 1) AS beklenen_seq,
        toInt64(max(seq) - min(seq) + 1) - toInt64(uniqExact(seq)) AS eksik_seq,
        toInt64(countIf(seq IS NOT NULL)) - toInt64(uniqExact(seq)) AS tekrar_seq,
        countIf(seq IS NULL) AS bos_seq
    FROM traffic_raw
    WHERE match(run_id, {runs:String})
    GROUP BY run_id
) AS s
INNER JOIN
(
    SELECT run_id, sum(eksik) AS eksik_sim_sn
    FROM
    (
        SELECT
            run_id,
            junction_id,
            toInt64(max(sim_time) - min(sim_time) + 1) - toInt64(uniqExact(sim_time)) AS eksik
        FROM traffic_raw
        WHERE match(run_id, {runs:String})
        GROUP BY run_id, junction_id
    )
    GROUP BY run_id
) AS j ON s.run_id = j.run_id
ORDER BY run_id;


-- [3] Süreklilik ve akış hızı: Spark pencereleri (traffic.metrics → traffic_metrics_dedup)
-- eksik_pencere: kavşak başına ilk ve son pencere arasında hiç gelmeyen pencere sayısı (toplam).
-- tekrar_gelen: Spark'ın iki kez yazdığı pencere (copies > 1; dedup görünümü ilkini kullanır).
-- kismi_pencere: kaydı pencere uzunluğundan az olan pencere; ic_eksik_pencere: bunların koşunun ilk
-- ve son penceresi dışında kalanı (gerçek kesinti).
SELECT
    run_id,
    extract(run_id, '_(fixed|adaptive)_') AS mod,
    sum(pencere) AS pencere_sayisi,
    sum(eksik) AS eksik_pencere,
    sum(tekrar) AS tekrar_gelen,
    sum(kismi) AS kismi_pencere,
    sum(ic_eksik) AS ic_eksik_pencere,
    sum(kayit) AS pencerelerdeki_kayit,
    round(sum(pencere) / nullIf((max(son_varis) - min(ilk_varis)) / 60000, 0), 2) AS pencere_per_dk
FROM
(
    SELECT
        run_id,
        junction_id,
        count() AS pencere,
        toInt64(round((max(window_start) - min(window_start)) / any(window_end - window_start))) + 1
            - toInt64(count()) AS eksik,
        countIf(copies > 1) AS tekrar,
        countIf(record_count < window_end - window_start) AS kismi,
        countIf(record_count < window_end - window_start
                AND window_start > ilk_pencere AND window_start < son_pencere) AS ic_eksik,
        sum(record_count) AS kayit,
        toUnixTimestamp64Milli(min(ingested_at)) AS ilk_varis,
        toUnixTimestamp64Milli(max(ingested_at)) AS son_varis
    FROM
    (
        SELECT
            *,
            min(window_start) OVER (PARTITION BY run_id, junction_id) AS ilk_pencere,
            max(window_start) OVER (PARTITION BY run_id, junction_id) AS son_pencere
        FROM traffic_metrics_dedup
        WHERE match(run_id, {runs:String})
    )
    GROUP BY run_id, junction_id
)
GROUP BY run_id
ORDER BY run_id;


-- [4] Gecikme, koşu başına (ms)
-- aktarim: ham kaydın ClickHouse'a varışı − üretildiği an (Kafka + ClickHouse'un Kafka okuması).
-- isleme: pencerenin ClickHouse'a ilk varışı − penceredeki ilk kaydın üretildiği an. Pencere süresini
--   de içerir (60 sim sn, hız katsayısı 5 ile ~12 gerçek sn). "tam" yalnız tam pencereleri sayar.
--   Koşunun son iki penceresi (son tam pencere ve tek kayıtlı kısmi pencere) yeni kayıt gelmediği için
--   ancak süre aşımıyla (METRICS_IDLE_TIMEOUT_SECONDS, 30 sn) yazılır; en yüksek değeri bunlar belirler,
--   p50/p95 koşu ortasındaki olağan gecikmeyi gösterir.
-- uctan_uca: plan SUMO'da uygulandığı an − kararı tetikleyen ilk ölçümün üretildiği an (yalnız adaptif).
SELECT
    r.run_id AS run_id,
    r.mod AS mod,
    r.aktarim_p50, r.aktarim_p95, r.aktarim_max,
    m.isleme_ort, m.isleme_p50, m.isleme_p95, m.isleme_max,
    m.isleme_tam_p50, m.isleme_tam_p95, m.isleme_tam_max,
    ifNull(e.uctan_uca_n, 0) AS uctan_uca_n, e.uctan_uca_ort, e.uctan_uca_p50, e.uctan_uca_p95, e.uctan_uca_max
FROM
(
    SELECT
        run_id,
        extract(run_id, '_(fixed|adaptive)_') AS mod,
        round(quantileExact(0.5)(toUnixTimestamp64Milli(ingested_at) - produced_at)) AS aktarim_p50,
        round(quantileExact(0.95)(toUnixTimestamp64Milli(ingested_at) - produced_at)) AS aktarim_p95,
        max(toUnixTimestamp64Milli(ingested_at) - produced_at) AS aktarim_max
    FROM traffic_raw
    WHERE match(run_id, {runs:String})
    GROUP BY run_id
) AS r
LEFT JOIN
(
    SELECT
        run_id,
        round(avg(processing_delay_ms)) AS isleme_ort,
        round(quantileExact(0.5)(processing_delay_ms)) AS isleme_p50,
        round(quantileExact(0.95)(processing_delay_ms)) AS isleme_p95,
        max(processing_delay_ms) AS isleme_max,
        round(quantileExactIf(0.5)(processing_delay_ms, record_count >= window_end - window_start)) AS isleme_tam_p50,
        round(quantileExactIf(0.95)(processing_delay_ms, record_count >= window_end - window_start)) AS isleme_tam_p95,
        maxIf(processing_delay_ms, record_count >= window_end - window_start) AS isleme_tam_max
    FROM traffic_metrics_dedup
    WHERE match(run_id, {runs:String})
    GROUP BY run_id
) AS m ON r.run_id = m.run_id
LEFT JOIN
(
    SELECT
        run_id,
        count() AS uctan_uca_n,
        round(avg(end_to_end_ms)) AS uctan_uca_ort,
        round(quantileExact(0.5)(end_to_end_ms)) AS uctan_uca_p50,
        round(quantileExact(0.95)(end_to_end_ms)) AS uctan_uca_p95,
        max(end_to_end_ms) AS uctan_uca_max
    FROM signal_events
    WHERE match(run_id, {runs:String}) AND end_to_end_ms IS NOT NULL
    GROUP BY run_id
) AS e ON r.run_id = e.run_id
ORDER BY run_id
SETTINGS join_use_nulls = 1;


-- [5] Gecikme ve akış hızı, mod başına (seçilen bütün koşular birlikte)
-- Yüzdelikler koşuların ortalaması değil, bütün ölçümler üzerinden hesaplanır.
SELECT
    r.mod AS mod,
    r.kosu AS kosu,
    r.kayit_per_sn_ort AS kayit_per_sn_ort,
    r.aktarim_p50 AS aktarim_p50,
    r.aktarim_p95 AS aktarim_p95,
    m.isleme_tam_p50 AS isleme_tam_p50,
    m.isleme_tam_p95 AS isleme_tam_p95,
    ifNull(e.plan_degisimi, 0) AS plan_degisimi,
    e.uctan_uca_p50 AS uctan_uca_p50,
    e.uctan_uca_p95 AS uctan_uca_p95
FROM
(
    SELECT
        mod,
        uniqExact(run_id) AS kosu,
        round(avg(kps), 2) AS kayit_per_sn_ort,
        round(quantileExactMerge(0.5)(a50)) AS aktarim_p50,
        round(quantileExactMerge(0.95)(a95)) AS aktarim_p95
    FROM
    (
        SELECT
            extract(run_id, '_(fixed|adaptive)_') AS mod,
            run_id,
            count() / nullIf((max(produced_at) - min(produced_at)) / 1000, 0) AS kps,
            quantileExactState(0.5)(toUnixTimestamp64Milli(ingested_at) - produced_at) AS a50,
            quantileExactState(0.95)(toUnixTimestamp64Milli(ingested_at) - produced_at) AS a95
        FROM traffic_raw
        WHERE match(run_id, {runs:String})
        GROUP BY run_id
    )
    GROUP BY mod
) AS r
LEFT JOIN
(
    SELECT
        extract(run_id, '_(fixed|adaptive)_') AS mod,
        round(quantileExactIf(0.5)(processing_delay_ms, record_count >= window_end - window_start)) AS isleme_tam_p50,
        round(quantileExactIf(0.95)(processing_delay_ms, record_count >= window_end - window_start)) AS isleme_tam_p95
    FROM traffic_metrics_dedup
    WHERE match(run_id, {runs:String})
    GROUP BY mod
) AS m ON r.mod = m.mod
LEFT JOIN
(
    SELECT
        extract(run_id, '_(fixed|adaptive)_') AS mod,
        count() AS plan_degisimi,
        round(quantileExact(0.5)(end_to_end_ms)) AS uctan_uca_p50,
        round(quantileExact(0.95)(end_to_end_ms)) AS uctan_uca_p95
    FROM signal_events
    WHERE match(run_id, {runs:String}) AND end_to_end_ms IS NOT NULL
    GROUP BY mod
) AS e ON r.mod = e.mod
ORDER BY mod
SETTINGS join_use_nulls = 1;


-- [6] Reddedilen mesajlar (kafka_rejected)
-- Bozuk mesajda koşu kimliği okunamayabilir; o yüzden hem topic toplamı hem seçilen koşulara ait olanlar.
SELECT
    topic,
    count() AS toplam,
    countIf(match(JSONExtractString(raw_message, 'run_id'), {runs:String})) AS secilen_kosulardan
FROM kafka_rejected
GROUP BY topic
ORDER BY topic;
