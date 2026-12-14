import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from schemas import STATION_SCHEMA


KAFKA_SERVER = os.getenv(
    "SPARK_KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "velib-stations"
)

CHECKPOINT_PATH = os.getenv(
    "CHECKPOINT_PATH",
    "/opt/spark/checkpoints/console"
)


def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("VelibRealTimeAnalytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_kafka_stream(spark):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )


def parse_messages(kafka_df):
    return (
        kafka_df.select(
            F.col("key").cast("string").alias("kafka_key"),

            F.from_json(
                F.col("value").cast("string"),
                STATION_SCHEMA
            ).alias("station"),

            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp")
        )
        .select(
            "station.*",
            "kafka_key",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp"
        )
        .withColumn(
            "collected_at",
            F.to_timestamp("collected_at")
        )
        .withColumn(
            "last_reported_at",
            F.to_timestamp(F.from_unixtime("last_reported"))
        )
    )


def display_stream(stations_df):
    return (
        stations_df.writeStream
        .queryName("velib_console")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )


def main():
    spark = create_spark_session()

    kafka_df = read_kafka_stream(spark)

    stations_df = parse_messages(kafka_df)

    stations_df.printSchema()

    query = display_stream(stations_df)

    query.awaitTermination()


if __name__ == "__main__":
    main()
