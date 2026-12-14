from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)

STATION_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("station_code", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("mechanical_bikes", IntegerType(), True),
    StructField("electric_bikes", IntegerType(), True),
    StructField("is_installed", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("collected_at", StringType(), True)
])
