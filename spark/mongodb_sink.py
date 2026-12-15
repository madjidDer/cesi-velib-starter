import os

from pyspark.sql import functions as F


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb:27017"
)

MONGO_DATABASE = os.getenv(
    "MONGO_DATABASE",
    "velib_analytics"
)


def write_to_mongodb(df, collection):
    (
        df.write
        .format("mongodb")
        .mode("append")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DATABASE)
        .option("collection", collection)
        .option("operationType", "replace")
        .option("idFieldList", "_id")
        .option("upsertDocument", "true")
        .save()
    )


def save_aggregations(batch_df, batch_id):
    documents = batch_df.withColumn(
        "_id",
        F.concat_ws(
            "_",
            F.col("station_id"),
            F.col("window_start").cast("string")
        )
    )

    write_to_mongodb(
        documents,
        "station_metrics_5min"
    )

    print(f"Batch {batch_id} : agrégations enregistrées")


def save_stations(batch_df, batch_id):
    from pyspark.sql.window import Window

    batch_df.persist()

    try:
        history_df = batch_df.withColumn(
            "_id",
            F.concat_ws(
                "_",
                F.col("station_id"),
                F.col("collected_at").cast("string")
            )
        )

        write_to_mongodb(
            history_df,
            "stations_history"
        )

        station_window = Window.partitionBy(
            "station_id"
        ).orderBy(
            F.col("collected_at").desc(),
            F.col("kafka_offset").desc()
        )

        current_df = (
            batch_df
            .withColumn(
                "row_number",
                F.row_number().over(station_window)
            )
            .filter(F.col("row_number") == 1)
            .drop("row_number")
            .withColumn("_id", F.col("station_id"))
        )

        write_to_mongodb(
            current_df,
            "stations_current"
        )

        print(f"Batch {batch_id} : stations enregistrées")

    finally:
        batch_df.unpersist()
