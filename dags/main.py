from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from api.video_stats import get_video_ids, get_playlist_id, get_video_data, save_to_json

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
