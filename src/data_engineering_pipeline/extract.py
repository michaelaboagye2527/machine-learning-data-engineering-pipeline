"""Extract Chicago traffic crash data and save it to Bronze storage."""

import json
import os
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
from dotenv import load_dotenv

import tempfile

from data_engineering_pipeline.config import STORAGE_BACKEND
from data_engineering_pipeline.storage import upload_file


load_dotenv()

API_URL = "https://data.cityofchicago.org/resource/u6pd-qa9d.json"
APP_TOKEN = os.getenv("CHICAGO_APP_TOKEN")


class TemporarySourceError(Exception):
    """Raised when the API experiences a temporary failure."""


def fetch_traffic_crash(
    start: date | None = None,
    end: date | None = None,
) -> list:
    """Fetch all matching traffic crash records from the Chicago API."""

    if (start is None) != (end is None):
        raise ValueError("Both start and end dates must be provided.")

    if start and end and start > end:
        raise ValueError("Start date cannot be after end date.")

    headers = {}
    if APP_TOKEN:
        headers["X-App-Token"] = APP_TOKEN
    # return records ordered by crash_date in ascending order
    params = {
        "$order": "crash_date ASC",
    }

    if start and end:
        next_day = end + timedelta(days=1)

        params["$where"] = (
            f"crash_date >= '{start.isoformat()}T00:00:00' "
            f"AND crash_date < '{next_day.isoformat()}T00:00:00'"
        )

    records = []
    page_size = 50000  # Maximum number of records per API request
    offset = 0

    # Establish an HTTP client
    try:
        with httpx.Client(timeout=60.0) as client:
            while True:
                page_params = {
                    **params,
                    "$limit": page_size,
                    "$offset": offset,
                }

                response = client.get(
                    API_URL,
                    params=page_params,
                    headers=headers,
                )
                # Handle temporal errors
                if response.status_code == 429 or response.status_code >= 500:
                    raise TemporarySourceError(f"Temporary API error: {response.status_code}")
                # catches other unsuccessful HTTP responses
                response.raise_for_status()

                # converts API responds to python data
                page = response.json()

                if not page:
                    break

                records.extend(page)

                if len(page) < page_size:
                    break

                offset += page_size

        return records

    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise TemporarySourceError(f"Temporary network error: {exc}") from exc



def save_bronze(
    payload: list,
    source: str = API_URL,
    bronze_dir: str = "data/bronze",
) -> str | Path:
    """Save the original API response locally or in Supabase Storage."""

    ingested_at = datetime.now(UTC)
    date_partition = f"ingest_date={ingested_at.strftime('%Y-%m-%d')}"

    record = {
        "_source": source,
        "_ingested_at": ingested_at.isoformat(),
        "data": payload,
    }

    file_name = f"{uuid.uuid4()}.json"

    # Local development: preserve the existing filesystem behaviour.
    if STORAGE_BACKEND == "local":
        output_dir = Path(bronze_dir) / date_partition
        output_dir.mkdir(parents=True, exist_ok=True)

        file_path = output_dir / file_name

        with file_path.open("w", encoding="utf-8") as file:
            json.dump(record, file, indent=4, ensure_ascii=False)

        return file_path

    # Production: upload directly to Supabase Storage.
    object_path = f"bronze/{date_partition}/{file_name}"

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_file = Path(temp_dir) / file_name

        with temp_file.open("w", encoding="utf-8") as file:
            json.dump(record, file, indent=4, ensure_ascii=False)

        file_ref = upload_file(
            source_path=temp_file,
            object_path=object_path,
        )

    return file_ref




def extract_and_save(
    start: date | None = None,
    end: date | None = None,
) -> str | Path:
    """Extract Chicago crash records and save them to Bronze storage."""

    payload = fetch_traffic_crash(start=start, end=end)
    file_ref = save_bronze(payload)

    print(f"Extracted {len(payload)} records.")
    print(f"Bronze file reference: {file_ref}")

    return file_ref

