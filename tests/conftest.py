import os
from unittest import mock

import pytest
from airflow.models import Variable, Connection, DagBag


@pytest.fixture
def api_key():
    with mock.patch.dict("os.environ", AIRFLOW_VAR_API_KEY= "MOCK_!234"):
        yield Variable.get("API_KEY")

@pytest.fixture
def channel_handle():
    with mock.patch.dict("os.environ", AIRFLOW_VAR_CHANNEL_HANDLE= "MRCHEESE"):
        yield Variable.get("CHANNEL_HANDLE")

@pytest.fixture
def mock_postgres_conn_vars():
    conn=Connection(
        login="MOCK_!234",
        password="MOCK_!234",
        host="mock_host",
        port=5432,
        schema="mock_schema",
    )
    conn_uri=conn.get_uri()
    with mock.patch.dict("os.environ", AIRFLOW_CONN_POSTGRES_DB_YT_ELT=conn_uri):
        yield Connection.get_connection_from_secrets(conn_id="POSTGRES_DB_YT_ELT")

@pytest.fixture
def dagbag():
    yield DagBag()
 #  above this is unit test