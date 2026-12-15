import unittest
from unittest.mock import patch, Mock

from producer.velib_producer import (
    normalize_station,
    fetch_stations
)


class TestProducer(unittest.TestCase):

    def setUp(self):
        self.timestamp = "2026-12-15T12:00:00+00:00"

        self.station = {
            "station_id": 123,
            "stationCode": "00123",
            "num_bikes_available": 10,
            "num_docks_available": 20,
            "num_bikes_available_types": [
                {"mechanical": 6},
                {"ebike": 4}
            ],
            "is_installed": 1,
            "is_renting": 1,
            "is_returning": 1,
            "last_reported": 1797336000
        }

    def test_normalize_station(self):
        result = normalize_station(
            self.station,
            self.timestamp
        )

        self.assertEqual(result["station_id"], "123")
        self.assertEqual(result["num_bikes_available"], 10)
        self.assertEqual(result["num_docks_available"], 20)
        self.assertEqual(result["collected_at"], self.timestamp)

    def test_bike_types(self):
        result = normalize_station(
            self.station,
            self.timestamp
        )

        self.assertEqual(result["mechanical_bikes"], 6)
        self.assertEqual(result["electric_bikes"], 4)

    def test_missing_station_id(self):
        self.station.pop("station_id")

        with self.assertRaises(ValueError):
            normalize_station(self.station, self.timestamp)

    def test_missing_optional_fields(self):
        result = normalize_station(
            {"station_id": 123},
            self.timestamp
        )

        self.assertIsNone(result["mechanical_bikes"])
        self.assertIsNone(result["electric_bikes"])
        self.assertIsNone(result["last_reported"])

    def test_invalid_station(self):
        with self.assertRaises(ValueError):
            normalize_station(None, self.timestamp)

    @patch("producer.velib_producer.requests.get")
    def test_fetch_stations(self, mock_get):
        response = Mock()

        response.json.return_value = {
            "data": {"stations": [self.station]}
        }

        mock_get.return_value = response

        self.assertEqual(fetch_stations(), [self.station])

    @patch("producer.velib_producer.requests.get")
    def test_invalid_api_response(self, mock_get):
        response = Mock()
        response.json.return_value = {"data": {}}

        mock_get.return_value = response

        with self.assertRaises(ValueError):
            fetch_stations()

    @patch("producer.velib_producer.requests.get")
    def test_http_error(self, mock_get):
        import requests

        response = Mock()

        response.raise_for_status.side_effect = (
            requests.exceptions.HTTPError("HTTP 500")
        )

        mock_get.return_value = response

        with self.assertRaises(requests.exceptions.HTTPError):
            fetch_stations()


if __name__ == "__main__":
    unittest.main()
