from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from api.video_stats import get_video_ids, get_playlist_id, get_video_data, save_to_json
from datawarehouse.dwh import staging_table, core_table
from dataquality.soda import ye_elt_data_quality
#local timezone
local_tz= pendulum.timezone("Asia/Shanghai")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': 'data@enineers.com',
    'email_on_failure': False,
    'email_on_retry': False,
    # 'retries': 1,
    # 'retry_delay': timedelta(minutes=5),
    'max_active_runs':1,
    'dagrun_timeout':timedelta(hours=1),
    'start_date': datetime(2026, 1, 1),
}

# varibales
staging_schema= 'staging'
core_schema= 'core'

with DAG(
    dag_id='produce_json',
    default_args=default_args,
    description='DAG to produce json file with raw data',
    schedule='0 14 * * *',
    catchup=False
) as dag:
    #define tasks
    playlist_id=get_playlist_id()
    video_ids=get_video_ids(playlist_id)
    extracted_data=get_video_data(video_ids)
    save_to_json(extracted_data)

    #define dependencies
    # playlist_id >> video_ids >> extracted_data >> save_to_json


with DAG(
    dag_id='update_db',
    default_args=default_args,
    description='DAG to process json file and insert data in db',
    schedule='0 15 * * *',
    catchup=False
) as dag:
    #define tasks
    update_staging=staging_table()
    update_core=core_table()

    #define dependencies
    # update_staging update_core >> extracted_data >> save_to_json


with DAG(
    dag_id='data_quality',
    default_args=default_args,
    description='DAG to check data quality on both layers in the db',
    schedule='0 16 * * *',
    catchup=False
) as dag:
    #define tasks
    soda_validate_staging=ye_elt_data_quality(staging_schema)
    soda_validate_core  = ye_elt_data_quality(core_schema)

    #define dependencies
    # soda_validate_staging >> soda_validate_staging
