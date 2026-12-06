"""traffic.raw topic'ini okur, kavşak ve koşu başına pencere göstergelerini hesaplar.

9 Aralık: pencere göstergeleri (windowing.py) loga (console) yazılır.
Ayarlar ortam değişkenlerinden gelir (.env -> docker-compose.yml); kodda adres ya da topic adı yok.
Spark yalnızca gösterge hesaplar; sinyal kararı A'nın karar servisindedir (PDF madde 4).
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

from windowing import window_metrics

# docs/sozlesme.md > traffic.raw
RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("junction_id", StringType()),
    StructField("sim_time", DoubleType()),
    StructField("seq", LongType()),
    StructField("produced_at", LongType()),
    StructField("queue", IntegerType()),
    StructField("waiting", DoubleType()),
    StructField("speed", DoubleType()),
    StructField("occupancy", DoubleType()),
])


def env(name):
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Ortam değişkeni eksik: {name}")
    return value


def env_number(name):
    try:
        return float(env(name))
    except ValueError:
        raise SystemExit(f"Ortam değişkeni sayı olmalı: {name}")


def parse_records(raw):
    """Kafka değerini sözleşme şemasıyla ayrıştırır; eksik ya da bozuk kaydı atar."""
    return (raw
            .select(from_json(col("value").cast("string"), RAW_SCHEMA).alias("r"))
            .select("r.*")
            # Girdi doğrulama: bozuk JSON ya da pencere hesabına giren alanı eksik kayıt atılır
            .filter(col("run_id").isNotNull()
                    & col("junction_id").isNotNull()
                    & col("sim_time").isNotNull() & (col("sim_time") >= 0)
                    & col("produced_at").isNotNull()
                    & col("queue").isNotNull() & col("waiting").isNotNull()
                    & col("speed").isNotNull() & col("occupancy").isNotNull()))


def main():
    spark = SparkSession.builder.appName("traffic-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP"))
           .option("subscribe", env("TOPIC_TRAFFIC_RAW"))
           .option("startingOffsets", env("SPARK_STARTING_OFFSETS"))
           .load())

    metrics = window_metrics(parse_records(raw),
                             window_s=env_number("METRICS_WINDOW_SECONDS"),
                             lateness_s=env_number("METRICS_LATENESS_SECONDS"),
                             idle_timeout_s=env_number("METRICS_IDLE_TIMEOUT_SECONDS"))

    query = (metrics.writeStream
             .format("console")
             .option("truncate", "false")
             .outputMode("append")
             # Süre aşımı (koşu sonu) veri gelmese de bu aralıkla kontrol edilir
             .trigger(processingTime=f"{env_number('METRICS_TRIGGER_SECONDS')} seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
