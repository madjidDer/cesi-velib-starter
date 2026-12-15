from pyspark.sql import functions as F


def calculate_indicators(df):
    """
    Calcule les indicateurs de disponibilité
    pour chaque observation d'une station Vélib'.
    """

    return (
        df

        # Nombre total de vélos disponibles
        .withColumn(
            "available_bikes",
            F.col("num_bikes_available")
        )

        # Nombre de places libres
        .withColumn(
            "available_docks",
            F.col("num_docks_available")
        )

        # Station vide : aucun vélo disponible
        .withColumn(
            "is_empty",
            F.col("num_bikes_available") == 0
        )

        # Station presque vide : entre 1 et 3 vélos
        .withColumn(
            "is_nearly_empty",
            (F.col("num_bikes_available") > 0)
            & (F.col("num_bikes_available") <= 3)
        )

        # Station saturée : aucune place disponible
        .withColumn(
            "is_full",
            F.col("num_docks_available") == 0
        )

        # Station presque saturée : entre 1 et 3 places
        .withColumn(
            "is_nearly_full",
            (F.col("num_docks_available") > 0)
            & (F.col("num_docks_available") <= 3)
        )

        # Taux d'occupation d'après la capacité déclarée
        .withColumn(
            "occupancy_rate",
            F.when(
                F.col("capacity") > 0,
                F.round(
                    F.col("num_bikes_available")
                    / F.col("capacity") * 100,
                    2
                )
            )
        )

        # Station opérationnelle pour emprunter un vélo
        .withColumn(
            "is_operational",
            (F.col("is_installed") == 1)
            & (F.col("is_renting") == 1)
        )

        # Ancienneté du dernier état transmis par la station
        .withColumn(
            "data_age_seconds",
            F.when(
                F.col("last_reported_at").isNotNull(),
                F.greatest(
                    F.unix_timestamp(F.col("collected_at"))
                    - F.unix_timestamp(F.col("last_reported_at")),
                    F.lit(0)
                )
            )
        )
    )
