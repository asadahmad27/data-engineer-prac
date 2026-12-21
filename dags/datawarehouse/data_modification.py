import logging

logger = logging.getLogger(__name__)
table= 'yt_api'

def insert_rows(conn, cur, schema, row):
    try:
        print(row, "heheheheh inside")
        if schema == 'staging':
            video_id='video_id'
            cur.execute(
                f""" INSERT INTO {schema}.{table}("Video_ID", "Video_Title", "Upload_Date", "Duration", "Video_Views", "Like_Count", "Comment_Count")
                VALUES (%(video_id)s, %(title)s, %(publishedAt)s, %(duration)s, %(viewsCount)s, %(likeCount)s, %(commentCount)s);
                """,row
            )
        else:
            video_id = 'Video_ID'
            cur.execute(
                f""" INSERT INTO {schema}.{table}("Video_ID", "Video_Title", "Upload_Date", "Duration", "Video_Type", "Video_Views", "Like_Count", "Comment_Count")
                           VALUES (%(Video_ID)s, %(Video_Title)s, %(Upload_Date)s, %(Duration)s, %(Video_Type)s , %(Video_Views)s, %(Like_Count)s, %(Comment_Count)s);
                           """, row
            )

        conn.commit()
        logger.info(f"inserted rown with {row[video_id]} into {schema}.{table}")
    except Exception as e:
        logger.error(f"Error inserting row with {row[video_id]} into {schema}.{table}")
        raise e

def update_rows(conn, cur, schema, row):
    try:
        #staging
        if schema == 'staging':
            video_id='video_id'
            upload_date='publishedAt'
            video_title='title'
            video_views='viewsCount'
            like_count='likeCount'
            comment_count='commentCount'
        #core
        else:
            video_id = 'Video_ID'
            upload_date='Upload_Date'
            video_title='Video_Title'
            video_views='Video_Views'
            like_count='Like_Count'
            comment_count='Comment_Count'

        cur.execute(
            f""" UPDATE {schema}.{table}
            SET "Video_Title"=%({video_title})s,
            "Video_Views"=%({video_views})s,
            "Like_Count"=%({like_count})s,
            "Comment_Count"=%({comment_count})s
            WHERE "Video_ID" = %({video_id})s AND "Upload_Date" = %({upload_date})s;
            """,row
        )

        conn.commit()
        logger.info(f"updated row with {row[video_id]} into {schema}.{table}")
    except Exception as e:
        logger.error(f"Error updating row with {row} into {schema}.{table}")
        raise e

def delete_rows(conn, cur, schema, ids_to_delete):
    try:
        ids_to_delete=f"""" ({','.join(f"'{id}'" for id in ids_to_delete)})"""
        cur.execute(
            f""" DELETE FROM {schema}.{table}
            WHERE "Video_ID"  IN %({ids_to_delete});"""
        )
    except Exception as e:
        logger.error(f"Error deleting row with {ids_to_delete} into {schema}.{table}")
        raise e
