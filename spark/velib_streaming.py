import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import STATION_SCHEMA
from transformations import clean_stations
from aggregations import aggregate_stations
from station_information import (
    load_station_information,
    enrich_stations
)
from mongodb_sink import (
    save_stations,
    save_aggregations
)
from indicators import calculate_indicators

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
    "/opt/spark/checkpoints/aggregations"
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
        .option("maxOffsetsPerTrigger", 10000)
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
        .queryName("velib_aggregations")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 10)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )


def stream_stations_to_mongodb(df):
    return (
        df.writeStream
        .queryName("velib_mongodb_stations")
        .outputMode("append")
        .foreachBatch(save_stations)
        .option(
            "checkpointLocation",
            "/opt/spark/checkpoints/mongodb_stations"
        )
        .trigger(processingTime="30 seconds")
        .start()
    )


def stream_aggregations_to_mongodb(df):
    return (
        df.writeStream
        .queryName("velib_mongodb_aggregations")
        .outputMode("append")
        .foreachBatch(save_aggregations)
        .option(
            "checkpointLocation",
            "/opt/spark/checkpoints/mongodb_aggregations_v2"
        )
        .trigger(processingTime="30 seconds")
        .start()
    )


def main():
    spark = create_spark_session()

    information_df = load_station_information(spark)

    kafka_df = read_kafka_stream(spark)

    stations_df = parse_messages(kafka_df)

    cleaned_df = clean_stations(
        stations_df,
        deduplicate=True
    )

    enriched_df = enrich_stations(
        cleaned_df,
        information_df
    )

    indicators_df = calculate_indicators(enriched_df)

    aggregation_source = clean_stations(
        stations_df,
        deduplicate=True
    )

    aggregation_source = enrich_stations(
        aggregation_source,
        information_df
    )

    aggregation_source = calculate_indicators(
        aggregation_source
    )

    aggregated_df = aggregate_stations(
        aggregation_source
    )

    stream_stations_to_mongodb(indicators_df)

    stream_aggregations_to_mongodb(aggregated_df)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
