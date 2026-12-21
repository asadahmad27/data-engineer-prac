from datetime import timedelta,datetime
import logging

logger = logging.getLogger(__name__)

def parse_duration(duration_str):
    duration_str =duration_str.replace("P","").replace("T","")
    # P1DT2H30M45S
    # 1D2H30M45S
    components= ['D','H','M','S']
    values = {'D':0, 'H':0, 'M':0, 'S':0}

    for component in components:
        if component in duration_str:
            value, duration_str = duration_str.split(component)
            values[component] = int(value)


    total_duration = timedelta(days=values['D'],hours=values['H'],minutes=values['M'],seconds=values['S'])
    return total_duration

def transform_data(row):

    logger.info(row)
    duration_td=parse_duration(row['Duration'])
    row['Video_Type']='Normal'
    row['Duration'] = (datetime.min + duration_td).time()
    if duration_td.total_seconds() <= 60:
        row['Video_Type'] = "Short"
    return row