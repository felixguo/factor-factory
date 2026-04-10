from abc import ABC, abstractmethod
from typing import Any
import pandas as pd


class DataSourceAdapter(ABC):
    @abstractmethod
    def fetch(self, query: Any, params: dict) -> pd.DataFrame:
        """Execute query with rendered params, return DataFrame."""
        ...


class MockAdapter(DataSourceAdapter):
    """Returns fixed data regardless of query. For tests only."""
    def __init__(self, data: pd.DataFrame):
        self._data = data

    def fetch(self, query: Any, params: dict) -> pd.DataFrame:
        return self._data.copy()


class ClickHouseAdapter(DataSourceAdapter):
    def __init__(self, host: str, port: int, database: str):
        self._host = host
        self._port = port
        self._database = database
        self._client = None

    def _get_client(self):
        if self._client is None:
            import clickhouse_connect
            self._client = clickhouse_connect.get_client(
                host=self._host, port=self._port, database=self._database
            )
        return self._client

    def fetch(self, query: str, params: dict) -> pd.DataFrame:
        return self._get_client().query_df(query)


class ElasticsearchAdapter(DataSourceAdapter):
    def __init__(self, host: str, port: int):
        self._host = host
        self._port = port
        self._client = None

    def _get_client(self):
        if self._client is None:
            from elasticsearch import Elasticsearch
            self._client = Elasticsearch(f"http://{self._host}:{self._port}")
        return self._client

    def fetch(self, query: dict, params: dict) -> pd.DataFrame:
        client = self._get_client()
        index = query.get("index", "*")
        body = query.get("body", {"query": {"match_all": {}}})
        resp = client.search(index=index, body=body)
        hits = resp["hits"]["hits"]
        return pd.DataFrame([h["_source"] for h in hits])
