import json
from datetime import date

from airflow.models import Variable
from airflow.decorators import task
# from airflow.decorators import task

import requests

# import os
# from dotenv import load_dotenv
# load_dotenv(dotenv_path='../../.env')
# API_KEY = os.getenv("API_KEY")
# CHANNEL_HANDLE=os.getenv("CHANNEL_HANDLE")
#---->  now we are getting variables through airflow config

API_KEY = Variable.get("API_KEY")
CHANNEL_HANDLE= Variable.get("CHANNEL_HANDLE")


MAX_RESULTS=50

@task
def get_playlist_id():

    try:
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&maxResults=1&forHandle={CHANNEL_HANDLE}&key={API_KEY}"

        response = requests.get(url)
        response.raise_for_status()
        data=response.json()
        channel_items=data["items"][0]
        channel_playlist_id=channel_items['contentDetails']['relatedPlaylists']['uploads']

        print(channel_playlist_id)
        return channel_playlist_id
    except requests.exceptions.RequestException as e:
        raise e

@task
def get_video_ids(playlist_id):
    base_url=f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={MAX_RESULTS}&playlistId={playlist_id}&key={API_KEY}"
    print(base_url)
    video_ids=[]
    page_token=None
    try:
        while True:
            url=base_url
            if page_token:
                url += f"&pageToken={page_token}"

            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get("items", []):
                video_id=item["contentDetails"]["videoId"]
                video_ids.append(video_id)

            page_token=data.get("nextPageToken")

            if not page_token:
                break

        return video_ids

    except requests.exceptions.RequestException as e:
        raise e

@task
def get_video_data(video_ids):
    extracted_data=[]

    def batch_list(video_id_list,batch_size):
        for video_idd in range(0, len(video_id_list), batch_size):
            yield video_id_list[video_idd:video_idd+batch_size]
    try:
        for batch in batch_list(video_ids,MAX_RESULTS):
            video_id_str= ",".join(batch)
            url = f"https://youtube.googleapis.com/youtube/v3/videos?part=contentDetails&part=snippet&part=statistics&id={video_id_str}&key={API_KEY}"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get("items", []):
                video_id=item["id"]
                snippet=item["snippet"]
                contentDetails=item["contentDetails"]
                statistics=item["statistics"]

                video_data={
                    "video_id": video_id,
                    "title":snippet["title"],
                    "publishedAt":snippet["publishedAt"],
                    "duration":contentDetails["duration"],
                    "viewsCount":statistics.get("viewCount",None),
                    "likeCount":statistics.get("likeCount",None),
                    "commentCount":statistics.get("commentCount",None),

                }
                extracted_data.append(video_data)

        return extracted_data

    except Exception as e:
        raise e

@task
def save_to_json(extracted_data):
    file_path=f"./data/yt_data_{date.today()}.json"

    with open(file_path,"w",encoding='utf-8') as fp:
        json.dump(extracted_data,fp,ensure_ascii=False,indent=4)


if __name__ == '__main__':
    pl_id = get_playlist_id()
    video_ids = get_video_ids(pl_id)
    video_data = get_video_data(video_ids)

    save_to_json(video_data)