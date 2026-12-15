from pyspark.sql import functions as F


def clean_stations(df, deduplicate=True):
    """Nettoie et valide les observations des stations."""

    cleaned_df = (
        df

        # Vérification des champs obligatoires
        .filter(F.col("station_id").isNotNull())
        .filter(F.trim(F.col("station_id")) != "")
        .filter(F.col("collected_at").isNotNull())

        # Vérification des nombres de vélos et de places
        .filter(F.col("num_bikes_available") >= 0)
        .filter(F.col("num_docks_available") >= 0)

        # Nettoyage des valeurs optionnelles
        .withColumn(
            "mechanical_bikes",
            F.when(
                F.col("mechanical_bikes") >= 0,
                F.col("mechanical_bikes")
            )
        )
        .withColumn(
            "electric_bikes",
            F.when(
                F.col("electric_bikes") >= 0,
                F.col("electric_bikes")
            )
        )

        # Vérification des statuts
        .withColumn(
            "is_installed",
            F.when(
                F.col("is_installed").isin(0, 1),
                F.col("is_installed")
            )
        )
        .withColumn(
            "is_renting",
            F.when(
                F.col("is_renting").isin(0, 1),
                F.col("is_renting")
            )
        )
        .withColumn(
            "is_returning",
            F.when(
                F.col("is_returning").isin(0, 1),
                F.col("is_returning")
            )
        )
    )
    if deduplicate:
        return (
            cleaned_df
            .withWatermark("collected_at", "10 minutes")
            .dropDuplicates(["station_id", "collected_at"])
        )

    return cleaned_df
