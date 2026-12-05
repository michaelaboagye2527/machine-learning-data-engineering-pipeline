
import os
import json
import httpx

from dotenv import load_dotenv
from supabase import ClientOptions, create_client

load_dotenv(override=True)

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_SECRET_KEY = os.getenv("SUPABASE_SECRET_KEY")

if not SUPABASE_URL or not SUPABASE_SECRET_KEY:
    raise ValueError("Supabase credentials are missing.")

http_client = httpx.Client(http2=False, timeout=30.0)

object_path = "connectivity_test/test.json"
uploaded = False

try:
    options = ClientOptions(httpx_client=http_client)

    supabase = create_client(
        SUPABASE_URL,
        SUPABASE_SECRET_KEY,
        options=options,
    )

    bucket = supabase.storage.from_("traffic-crash-data")

    # Sample JSON data
    sample_data = {
        "project": "Chicago Traffic Crashes Pipeline",
        "layer": "bronze",
        "test": True,
    }

    file_content = json.dumps(sample_data).encode("utf-8")

    # Upload
    bucket.upload(
        object_path,
        file_content,
        file_options={
            "content-type": "application/json",
            "upsert": "true",
        },
    )
    uploaded = True
    print("Upload successful!")

    # Download
    downloaded_content = bucket.download(object_path)

    downloaded_data = json.loads(downloaded_content.decode("utf-8"))

    print("Download successful!")
    print("Downloaded data:", downloaded_data)

    assert downloaded_data == sample_data
    print("Verification successful: uploaded and downloaded data match.")

finally:
    if uploaded:
        bucket.remove([object_path])
        print("Test file cleaned up.")

    http_client.close()
