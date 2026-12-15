from pyspark.sql import functions as F


def aggregate_stations(df):
    return (
        df
        .withWatermark("collected_at", "10 minutes")
        .groupBy(
            F.window("collected_at", "5 minutes"),
            F.col("station_id")
        )
        .agg(
            F.first("station_name", ignorenulls=True)
            .alias("station_name"),

            F.count("*")
            .alias("observation_count"),

            F.round(F.avg("available_bikes"), 2)
            .alias("avg_available_bikes"),

            F.round(F.avg("available_docks"), 2)
            .alias("avg_available_docks"),

            F.min("available_bikes")
            .alias("min_available_bikes"),

            F.max("available_bikes")
            .alias("max_available_bikes"),

            F.round(F.avg("mechanical_bikes"), 2)
            .alias("avg_mechanical_bikes"),

            F.round(F.avg("electric_bikes"), 2)
            .alias("avg_electric_bikes"),

            F.round(F.avg("occupancy_rate"), 2)
            .alias("avg_occupancy_rate")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "station_id",
            "station_name",
            "observation_count",
            "avg_available_bikes",
            "avg_available_docks",
            "min_available_bikes",
            "max_available_bikes",
            "avg_mechanical_bikes",
            "avg_electric_bikes",
            "avg_occupancy_rate"
        )
    )
