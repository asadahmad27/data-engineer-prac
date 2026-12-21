import json
from datetime import date
import logging

logger = logging.getLogger(__name__)

def load_data():
    file_path= f"/opt/airflow/data/yt_data_{date.today()}.json"

    try:
        logger.info(f"Loading data from {file_path}, yt_data_{date.today()}")

        with open(file_path,'r',encoding='utf-8') as raw_data:
            data = json.load(raw_data)
            return data

    except FileNotFoundError:
        logger.error(f"not found: {file_path}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JOSN in file :{file_path}")
        raise