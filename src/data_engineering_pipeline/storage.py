
"""Manage local and Supabase Storage file operations."""

import mimetypes
import shutil
from pathlib import Path

import httpx
from supabase import ClientOptions, create_client

from data_engineering_pipeline.config import (
    STORAGE_BACKEND,
    SUPABASE_BUCKET,
    SUPABASE_SECRET_KEY,
    SUPABASE_URL,
)

SUPABASE_PREFIX = "supabase://"


def create_storage_client():
    """Create a Supabase client using HTTP/1.1."""

    if not SUPABASE_URL or not SUPABASE_SECRET_KEY:
        raise ValueError("Supabase credentials are missing.")

    http_client = httpx.Client(
        http2=False,
        timeout=30.0,
    )

    options = ClientOptions(httpx_client=http_client)

    client = create_client(
        SUPABASE_URL,
        SUPABASE_SECRET_KEY,
        options=options,
    )

    return client, http_client


def upload_file(
    source_path: str | Path,
    object_path: str | None = None,
) -> str:
    """Upload a local file or retain it in local storage."""

    source_path = Path(source_path)

    if not source_path.is_file():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    # Local storage requires no upload.
    if STORAGE_BACKEND == "local":
        return str(source_path)

    if STORAGE_BACKEND != "supabase":
        raise ValueError(f"Unsupported storage backend: {STORAGE_BACKEND}")

    if not object_path:
        raise ValueError("object_path is required for Supabase uploads.")

    content_type, _ = mimetypes.guess_type(source_path.name)

    client, http_client = create_storage_client()

    try:
        bucket = client.storage.from_(SUPABASE_BUCKET)

        with source_path.open("rb") as file:
            bucket.upload(
                object_path,
                file.read(),
                file_options={
                    "content-type": content_type or "application/octet-stream",
                    "upsert": "true",
                },
            )

        print(f"File uploaded: {object_path}")

        return f"{SUPABASE_PREFIX}{object_path}"

    finally:
        http_client.close()


def download_file(
    file_ref: str | Path,
    destination_path: str | Path,
) -> Path:
    """Download a Supabase object or copy a local file."""

    file_ref = str(file_ref)
    destination_path = Path(destination_path)

    destination_path.parent.mkdir(parents=True, exist_ok=True)

    # Handle local files.
    if not file_ref.startswith(SUPABASE_PREFIX):
        source_path = Path(file_ref)

        if not source_path.is_file():
            raise FileNotFoundError(f"Local file not found: {source_path}")

        if source_path.resolve() != destination_path.resolve():
            shutil.copy2(source_path, destination_path)

        return destination_path

    # Handle Supabase objects.
    if STORAGE_BACKEND != "supabase":
        raise ValueError(
            "Cannot download a Supabase object when local storage is active."
        )

    object_path = file_ref.removeprefix(SUPABASE_PREFIX)

    client, http_client = create_storage_client()

    try:
        bucket = client.storage.from_(SUPABASE_BUCKET)

        file_content = bucket.download(object_path)

        destination_path.write_bytes(file_content)

        print(f"File downloaded: {object_path}")

        return destination_path

    finally:
        http_client.close()


def list_files(folder: str = "") -> list:
    """List files in a Supabase bucket or local directory."""

    if STORAGE_BACKEND == "local":
        directory = Path(folder)

        if not directory.exists():
            return []

        return [str(path) for path in directory.rglob("*") if path.is_file()]

    client, http_client = create_storage_client()

    try:
        bucket = client.storage.from_(SUPABASE_BUCKET)
        return bucket.list(folder)

    finally:
        http_client.close()


def delete_file(file_ref: str | Path) -> None:
    """Delete a local file or Supabase object."""

    file_ref = str(file_ref)

    if file_ref.startswith(SUPABASE_PREFIX):
        if STORAGE_BACKEND != "supabase":
            raise ValueError("Supabase storage is not the active backend.")

        object_path = file_ref.removeprefix(SUPABASE_PREFIX)

        client, http_client = create_storage_client()

        try:
            bucket = client.storage.from_(SUPABASE_BUCKET)
            bucket.remove([object_path])

        finally:
            http_client.close()

    elif STORAGE_BACKEND == "local":
        path = Path(file_ref)

        if path.is_file():
            path.unlink()
