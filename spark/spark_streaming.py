import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "weather-raw"

WEATHER_SCHEMA = StructType([
    StructField("city",           StringType(),  nullable=True),
    StructField("country",        StringType(),  nullable=True),
    StructField("fetched_at",     StringType(),  nullable=True),
    StructField("temperature_c",  DoubleType(),  nullable=True),
    StructField("feels_like_c",   DoubleType(),  nullable=True),
    StructField("humidity_pct",   IntegerType(), nullable=True),
    StructField("pressure_hpa",   IntegerType(), nullable=True),
    StructField("wind_speed_ms",  DoubleType(),  nullable=True),
    StructField("wind_direction", IntegerType(), nullable=True),
    StructField("condition",      StringType(),  nullable=True),
    StructField("description",    StringType(),  nullable=True),
    StructField("clouds_pct",     IntegerType(), nullable=True),
    StructField("visibility_m",   IntegerType(), nullable=True),
    StructField("sunrise",        StringType(),  nullable=True),
    StructField("sunset",         StringType(),  nullable=True),
])


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("WeatherStreaming")
        # Kafka connector — downloaded automatically on first run
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw
        .select(from_json(col("value").cast("string"), WEATHER_SCHEMA).alias("w"))
        .select("w.*")
        .filter(col("temperature_c").isNotNull())
        .withColumn(
            "is_extreme",
            when((col("temperature_c") > 35) | (col("temperature_c") < -10), True).otherwise(False),
        )
        .withColumn(
            "storm_alert",
            when(col("wind_speed_ms") > 20, True).otherwise(False),
        )
        .withColumn("processed_at", current_timestamp())
    )

    query = (
        parsed.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 50)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
