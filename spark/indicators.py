from pyspark.sql import functions as F


def calculate_indicators(df):
    return (
        df

        .withColumn(
            "available_bikes",
            F.col("num_bikes_available")
        )

        .withColumn(
            "available_docks",
            F.col("num_docks_available")
        )

        .withColumn(
            "is_empty",
            F.col("available_bikes") == 0
        )

        .withColumn(
            "is_nearly_empty",
            F.col("available_bikes").between(1, 3)
        )

        .withColumn(
            "is_full",
            F.col("available_docks") == 0
        )

        .withColumn(
            "is_nearly_full",
            F.col("available_docks").between(1, 3)
        )

        .withColumn(
            "capacity_anomaly",
            F.when(
                F.col("capacity") > 0,
                F.col("available_bikes") > F.col("capacity")
            )
        )

        .withColumn(
            "occupancy_rate",
            F.when(
                (F.col("capacity") > 0)
                & (F.col("available_bikes") <= F.col("capacity")),
                F.round(
                    F.col("available_bikes")
                    / F.col("capacity") * 100,
                    2
                )
            )
        )

        .withColumn(
            "is_operational",
            (F.col("is_installed") == 1)
            & (F.col("is_renting") == 1)
        )

        .withColumn(
            "data_age_seconds",
            F.when(
                F.col("last_reported_at").isNotNull(),
                F.greatest(
                    F.unix_timestamp("collected_at")
                    - F.unix_timestamp("last_reported_at"),
                    F.lit(0)
                )
            )
        )
    )
