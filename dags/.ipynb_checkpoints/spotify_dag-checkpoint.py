from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
from dotenv import load_dotenv

from scripts.api_utils import get_access_token, get_artist_metadata, get_albums
from scripts.s3_utils import create_s3_client, upload_csv

load_dotenv()

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def run_spotify_pipeline(**context):
    # --- Config (could be moved to Airflow Variables later) ---
    artist_name = os.getenv("ARTIST_NAME", "Taylor Swift")
    market = os.getenv("SPOTIFY_MARKET", "US")
    bucket_name = os.getenv("S3_BUCKET_NAME")

    if not bucket_name:
        raise ValueError("S3_BUCKET_NAME is not set in environment or Airflow Variables.")

    client_id = os.getenv("SPOTIFY_CLIENT_ID")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET")
    if not client_id or not client_secret:
        raise ValueError("SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET are not set.")

    # --- Auth ---
    access_token = get_access_token(client_id, client_secret)

    # --- Extract artist metadata (to get canonical ID + name) ---
    artist_meta = get_artist_metadata(artist_name, access_token)
    artist_id = artist_meta["id"]
    artist_slug = artist_meta["name"].replace(" ", "_").lower()

    # --- Extract albums (returns a Pandas DataFrame) ---
    albums_df = get_albums(artist_id, access_token, country=market)

    # --- Load to S3 ---
    s3_client = create_s3_client()  # uses your profile by default
    run_date = context["ds_nodash"]  # e.g., 20250131
    prefix = f"spotify_data/artist={artist_slug}/run_date={run_date}"

    s3_key = upload_csv(
        s3_client=s3_client,
        bucket_name=bucket_name,
        csv_data=albums_df,           # DataFrame supported by your upload_csv
        prefix=prefix
    )

    # simple log to Airflow task logs
    print(f"Uploaded to s3://{bucket_name}/{s3_key}")

with DAG(
    dag_id="spotify_discography_dag",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["spotify", "s3", "etl"],
) as dag:

    run_pipeline = PythonOperator(
        task_id="run_spotify_etl",
        python_callable=run_spotify_pipeline,
        provide_context=True,  # needed to access ds_nodash, etc.
    )

    run_pipeline
