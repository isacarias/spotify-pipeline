import os
import requests
import logging
from typing import Optional, Dict
from dotenv import load_dotenv
import base64
import pandas as pd
 
load_dotenv() # Load .env variables

# Set up logger for Airflow/task debugging
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def make_api_request(
    url: str,
    params: Optional[Dict] = None,
    headers: Optional[Dict] = None,
    timeout: int = 10
) -> str:
    """
    Make a generic GET request to an API.

    Args:
        url (str): The full API endpoint 
        params (dict, optional): URL query parameters 
        headers (dict, optional): HTTP headers (auth, content-type)
        timeout (int): Timeout limit (seconds)

    Returns:
        str: Raw response content (CSV or JSON)
    """
    try:
        response = requests.get(url, params=params, headers=headers, timeout=timeout)
        response.raise_for_status()
        logger.info(f"✅ API request successful: {url}")
        return response.text
        
    except requests.RequestException as e:
        logger.error(f"❌ API request failed: {e}")
        raise



def get_access_token(client_id, client_secret):
    credentials = f"{client_id}:{client_secret}"
    encoded_credentials = base64.b64encode(credentials.encode()).decode()
    
    token_url = "https://accounts.spotify.com/api/token"
    headers = {"Authorization": f"Basic {encoded_credentials}"}
    data = {"grant_type": "client_credentials"}
    
    response = requests.post(token_url, headers=headers, data=data)
    return response.json()["access_token"]


def get_artist_metadata(artist_name, access_token):
    url = "https://api.spotify.com/v1/search"
    headers = {"Authorization": f"Bearer {access_token}"}
    params = {
        "q": artist_name,
        "type": "artist",
        "limit": 1
    }

    response = requests.get(url, headers=headers, params=params)
    response.raise_for_status()

    items = response.json()["artists"]["items"]
    if not items:
        raise ValueError("Artist not found.")

    return {
    "id": items[0]["id"],
    "name": items[0]["name"],
    "followers": items[0]["followers"]["total"],
    "popularity": items[0]["popularity"],
    "genres": items[0]["genres"]
    }


def get_albums(artist_id, access_token, country="FR"):
    albums = []
    seen_album_ids = set()
    url = f"https://api.spotify.com/v1/artists/{artist_id}/albums"
    headers = {"Authorization": f"Bearer {access_token}"}
    params = {
        "include_groups": "album,single",
        "limit": 50,
        "market": country
    }

    while url:
        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()
        data = response.json()
        # print(json.dumps(data, indent=2))

        for album in data["items"]:
            if album["id"] not in seen_album_ids:
                albums.append({
                    "album_id": album["id"],
                    "album_name": album["name"],
                    "release_date": album["release_date"],
                    "total_tracks": album["total_tracks"]
                })
                seen_album_ids.add(album["id"])
        

        url = data.get("next")  # Pagination
        params = None  # next URL already has all params
        

    return pd.DataFrame(albums)