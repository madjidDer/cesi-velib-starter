import unittest
from datetime import datetime, timezone
from uuid import uuid4

from pymongo import MongoClient

from mongodb_sink import latest_station_operation


class TestMongoDB(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.client = MongoClient(
            "mongodb://mongodb:27017",
            serverSelectionTimeoutMS=5000
        )

        cls.database_name = "velib_test_" + uuid4().hex

        cls.collection = cls.client[
            cls.database_name
        ]["stations_current"]

    @classmethod
    def tearDownClass(cls):
        cls.client.drop_database(cls.database_name)
        cls.client.close()

    def setUp(self):
        self.collection.delete_many({})

    def document(self, hour, bikes):
        return {
            "_id": "test-station",
            "station_id": "test-station",
            "collected_at": datetime(
                2026, 12, 15, hour, 0,
                tzinfo=timezone.utc
            ),
            "available_bikes": bikes
        }

    def write(self, document):
        self.collection.bulk_write([
            latest_station_operation(document)
        ])

    def test_first_insert(self):
        self.write(self.document(12, 10))

        self.assertEqual(
            self.collection.count_documents({}),
            1
        )

    def test_older_observation_rejected(self):
        self.write(self.document(12, 20))
        self.write(self.document(11, 5))

        result = self.collection.find_one({
            "_id": "test-station"
        })

        self.assertEqual(result["available_bikes"], 20)

    def test_newer_observation_accepted(self):
        self.write(self.document(11, 5))
        self.write(self.document(12, 20))

        result = self.collection.find_one({
            "_id": "test-station"
        })

        self.assertEqual(result["available_bikes"], 20)

    def test_repeated_write_is_idempotent(self):
        document = self.document(12, 10)

        self.write(document)
        self.write(document)

        self.assertEqual(
            self.collection.count_documents({}),
            1
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
