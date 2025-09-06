from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os
from dotenv import load_dotenv
from pathlib import Path
import sys
import pandas as pd

project_root = Path(__file__).resolve().parents[1]
sys.path.append(str(project_root / "scripts"))

from api_utils import get_access_token, get_artist_metadata, get_albums
from s3_utils import create_s3_client, upload_csv

load_dotenv(dotenv_path=project_root / ".env")

default_args = {
    "owner": "isa-flow",
    "start_date": datetime(2025, 1, 1), # first interval?
    "retries": 1,
}

dag = DAG(
    "spotify_to_s3_dag",
    default_args=default_args,
    description="Fetch artist + album data from Spotify and store to S3",
    schedule_interval="@daily", 
    catchup=False,
)

# Global variables
artist_name = "Rosalía" # figure out how to not hardcode later - ask Jo
bucket_name = "spotify-dump-bucket"
s3_prefix = f"spotify/{artist_name.lower().replace(' ', '_')}"


# context**: Take all keyword arguments and pack them into a dictionary called context

def get_token(**context):
    token = get_access_token(
        os.getenv("SPOTIFY_CLIENT_ID"),
        os.getenv("SPOTIFY_CLIENT_SECRET")
    )
    context['ti'].xcom_push(key="access_token", value=token) # It stores the token using XCom (Airflow’s way to pass data between tasks).

def fetch_artist(**context):
    token = context['ti'].xcom_pull(key="access_token")
    artist = get_artist_metadata(artist_name, token)
    context['ti'].xcom_push(key="artist_id", value=artist["id"])

def fetch_albums(**context):
    token = context['ti'].xcom_pull(key="access_token")
    artist_id = context['ti'].xcom_pull(key="artist_id")
    albums_df = get_albums(artist_id, token)
    context['ti'].xcom_push(key="albums_df", value=albums_df.to_json())

def dump_to_s3(**context):
    albums_json = context['ti'].xcom_pull(key="albums_df")
    albums_df = pd.read_json(albums_json)

    s3 = create_s3_client()
    upload_csv(
        s3_client=s3,
        bucket_name=bucket_name,
        csv_data=albums_df,
        prefix=s3_prefix
    )

# Airflow Taskswha
get_token_task = PythonOperator(
    task_id="get_spotify_token",
    python_callable=get_token,
    provide_context=True,
    dag=dag,
)

fetch_artist_task = PythonOperator(
    task_id="get_artist_id",
    python_callable=fetch_artist,
    provide_context=True,
    dag=dag,
)

fetch_albums_task = PythonOperator(
    task_id="get_albums",
    python_callable=fetch_albums,
    provide_context=True,
    dag=dag,
)

upload_to_s3_task = PythonOperator(
    task_id="upload_to_s3",
    python_callable=dump_to_s3,
    provide_context=True,
    dag=dag,
)

get_token_task >> fetch_artist_task >> fetch_albums_task >> upload_to_s3_task
