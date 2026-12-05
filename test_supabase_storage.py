
import os

import httpx
from dotenv import load_dotenv
from supabase import ClientOptions, create_client

load_dotenv(override=True)

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_SECRET_KEY = os.getenv("SUPABASE_SECRET_KEY")

if not SUPABASE_URL or not SUPABASE_SECRET_KEY:
    raise ValueError("Supabase credentials are missing.")

# Configure HTTP/1.1
http_client = httpx.Client(
    http2=False,
    timeout=30.0,
)

try:
    options = ClientOptions(httpx_client=http_client)

    supabase = create_client(
        SUPABASE_URL,
        SUPABASE_SECRET_KEY,
        options=options,
    )

    bucket = supabase.storage.from_("traffic-crash-data")
    files = bucket.list()

    print("Supabase Storage connection successful!")
    print("Bucket: traffic-crash-data")
    print("Files currently in bucket:", len(files))

finally:
    http_client.close()
