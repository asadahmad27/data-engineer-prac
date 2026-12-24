import os
from unittest import mock
import psycopg2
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

 #=====  above this is unit test =============
@pytest.fixture
def airflow_variable():
    def get_airflow_variable(variable_name):
        env_var=f"AIRFLOW_VAR_{variable_name.upper()}"
        print(env_var,"hellooo")
        return os.getenv(env_var)

    return get_airflow_variable

@pytest.fixture
def real_postgres_connection():
   dbname=os.environ.get("ELT_DATABASE_NAME")
   user=os.environ.get("ELT_DATABASE_USERNAME")
   password=os.environ.get("ELT_DATABASE_PASSWORD")
   host=os.environ.get("POSTGRES_CONN_HOST")
   port=os.environ.get("POSTGRES_CONN_PORT")

   conn=None

   try:
       conn=psycopg2.connect(dbname=dbname,user=user,password=password,host=host,port=port)
       yield conn
   except psycopg2.Error as e:
        pytest.fail(f"Failed to connect to Postgres database:{e}")
   finally:
       if conn:
           conn.close()

