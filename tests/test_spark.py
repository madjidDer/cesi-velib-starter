import unittest
from datetime import datetime

from pyspark.sql import SparkSession

from transformations import clean_stations
from indicators import calculate_indicators
from aggregations import aggregate_stations


class TestSparkAnalytics(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[1]")
            .appName("VelibTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def station(
        self,
        station_id="123",
        bikes=10,
        docks=20,
        capacity=30,
        minute=0
    ):
        return {
            "station_id": station_id,
            "station_name": "Station test",
            "num_bikes_available": bikes,
            "num_docks_available": docks,
            "mechanical_bikes": 6,
            "electric_bikes": 4,
            "is_installed": 1,
            "is_renting": 1,
            "is_returning": 1,
            "capacity": capacity,
            "collected_at": datetime(2026, 12, 15, 12, minute),
            "last_reported_at": datetime(2026, 12, 15, 11, 59)
        }

    def test_negative_values(self):
        df = self.spark.createDataFrame([
            self.station(bikes=-1),
            self.station(station_id="456")
        ])

        self.assertEqual(
            clean_stations(df).count(),
            1
        )

    def test_empty_station_id(self):
        df = self.spark.createDataFrame([
            self.station(station_id=""),
            self.station(station_id="456")
        ])

        self.assertEqual(
            clean_stations(df).count(),
            1
        )

    def test_duplicate_observations(self):
        station = self.station()

        df = self.spark.createDataFrame([
            station,
            station,
            self.station(minute=1)
        ])

        self.assertEqual(
            clean_stations(df).count(),
            2
        )

    def test_empty_station(self):
        df = self.spark.createDataFrame([
            self.station(bikes=0)
        ])

        result = calculate_indicators(df).first()

        self.assertTrue(result.is_empty)
        self.assertFalse(result.is_nearly_empty)

    def test_nearly_empty_station(self):
        df = self.spark.createDataFrame([
            self.station(bikes=3)
        ])

        self.assertTrue(
            calculate_indicators(df).first().is_nearly_empty
        )

    def test_full_station(self):
        df = self.spark.createDataFrame([
            self.station(docks=0)
        ])

        self.assertTrue(
            calculate_indicators(df).first().is_full
        )

    def test_nearly_full_station(self):
        df = self.spark.createDataFrame([
            self.station(docks=2)
        ])

        self.assertTrue(
            calculate_indicators(df).first().is_nearly_full
        )

    def test_occupancy_rate(self):
        df = self.spark.createDataFrame([
            self.station(bikes=15, capacity=30)
        ])

        self.assertAlmostEqual(
            calculate_indicators(df).first().occupancy_rate,
            50.0
        )

    def test_capacity_anomaly(self):
        df = self.spark.createDataFrame([
            self.station(bikes=40, capacity=30)
        ])

        result = calculate_indicators(df).first()

        self.assertTrue(result.capacity_anomaly)
        self.assertIsNone(result.occupancy_rate)

    def test_zero_capacity(self):
        df = self.spark.createDataFrame([
            self.station(capacity=0)
        ])

        self.assertIsNone(
            calculate_indicators(df).first().occupancy_rate
        )

    def test_data_age(self):
        df = self.spark.createDataFrame([
            self.station()
        ])

        self.assertEqual(
            calculate_indicators(df).first().data_age_seconds,
            60
        )

    def test_five_minute_aggregation(self):
        df = self.spark.createDataFrame([
            self.station(bikes=10, minute=0),
            self.station(bikes=20, minute=1),
            self.station(bikes=30, minute=2)
        ])

        cleaned = clean_stations(df)
        indicators = calculate_indicators(cleaned)
        result = aggregate_stations(indicators).first()

        self.assertEqual(result.observation_count, 3)
        self.assertAlmostEqual(result.avg_available_bikes, 20.0)
        self.assertEqual(result.min_available_bikes, 10)
        self.assertEqual(result.max_available_bikes, 30)

    def test_separate_windows(self):
        df = self.spark.createDataFrame([
            self.station(minute=0),
            self.station(minute=4),
            self.station(minute=5)
        ])

        indicators = calculate_indicators(
            clean_stations(df)
        )

        self.assertEqual(
            aggregate_stations(indicators).count(),
            2
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
