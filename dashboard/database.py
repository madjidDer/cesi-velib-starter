import os

import pandas as pd
import streamlit as st

from pymongo import MongoClient


MONGO_URI = os.getenv(
    "DASHBOARD_MONGO_URI",
    "mongodb://localhost:27017"
)

DATABASE_NAME = os.getenv(
    "MONGO_DATABASE",
    "velib_analytics"
)


@st.cache_resource
def get_database():
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    return client[DATABASE_NAME]


@st.cache_data(ttl=30)
def load_current_stations():
    db = get_database()

    return pd.DataFrame(
        list(db.stations_current.find({}, {"_id": 0}))
    )


@st.cache_data(ttl=30)
def load_station_metrics(station_id):
    db = get_database()

    documents = list(
        db.station_metrics_5min
        .find(
            {"station_id": station_id},
            {"_id": 0}
        )
        .sort("window_start", -1)
        .limit(288)
    )

    df = pd.DataFrame(documents)

    if not df.empty:
        df = df.sort_values("window_start")

    return df
