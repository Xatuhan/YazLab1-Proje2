"""traffic.raw topic'ini okuyup sözleşmedeki şemayla ayrıştırır.

8 Aralık iskeleti: ayrıştırılan kayıtları loga (console) yazar.
Ayarlar ortam değişkenlerinden gelir (.env -> docker-compose.yml); kodda adres ya da topic adı yok.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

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


spark = SparkSession.builder.appName("traffic-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP"))
       .option("subscribe", env("TOPIC_TRAFFIC_RAW"))
       .option("startingOffsets", env("SPARK_STARTING_OFFSETS"))
       .load())

records = (raw
           .select(from_json(col("value").cast("string"), RAW_SCHEMA).alias("r"))
           .select("r.*")
           # Girdi doğrulama: bozuk JSON ya da kimlik/zaman alanı eksik kayıt atılır
           .filter(col("run_id").isNotNull()
                   & col("junction_id").isNotNull()
                   & col("sim_time").isNotNull()))

query = (records.writeStream
         .format("console")
         .option("truncate", "false")
         .outputMode("append")
         .start())
query.awaitTermination()
