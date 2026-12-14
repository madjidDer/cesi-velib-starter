from pyspark.sql import functions as F


def load_station_information(spark):
    """Charge les informations descriptives des stations."""

    return (
        spark.read
        .option("multiline", "true")
        .json("/opt/spark/data/station_information.json")

        .select(
            F.explode("data.stations").alias("station")
        )

        .select(
            F.col("station.station_id")
            .cast("string")
            .alias("station_id"),

            F.col("station.name")
            .alias("station_name"),

            F.col("station.lat")
            .cast("double")
            .alias("latitude"),

            F.col("station.lon")
            .cast("double")
            .alias("longitude"),

            F.col("station.capacity")
            .cast("int")
            .alias("capacity")
        )

        .filter(F.col("station_id").isNotNull())
        .dropDuplicates(["station_id"])
    )


def enrich_stations(stations_df, information_df):
    """Enrichit le flux avec les informations des stations."""

    return stations_df.join(
        F.broadcast(information_df),
        on="station_id",
        how="left"
    )
