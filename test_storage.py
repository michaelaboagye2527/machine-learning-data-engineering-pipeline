from pathlib import Path

from data_engineering_pipeline.storage import (
    upload_file,
    download_file,
    list_files,
    delete_file,
)

sample_file = Path("sample_storage_test.txt")
downloaded_file = Path("data/storage_test/downloaded_sample.txt")

object_path = "connectivity_test/storage_module_sample.txt"
file_ref = None

sample_file.write_text(
    "Chicago Traffic Crashes Pipeline - Supabase Test",
    encoding="utf-8",
)

try:
    # Upload the sample file to Supabase
    file_ref = upload_file(
        sample_file,
        object_path=object_path,
    )
    print("Uploaded reference:", file_ref)

    # Download it back
    result = download_file(
        file_ref,
        downloaded_file,
    )
    print("Downloaded file:", result)

    # Verify the downloaded content
    original = sample_file.read_text(encoding="utf-8")
    downloaded = downloaded_file.read_text(encoding="utf-8")

    assert original == downloaded
    print("Content verification successful!")

    # List files in the test folder
    files = list_files("connectivity_test")
    print("Files found:", files)

finally:
    # Remove the uploaded object
    if file_ref is not None:
        delete_file(file_ref)

    # Clean up local test files
    sample_file.unlink(missing_ok=True)
    downloaded_file.unlink(missing_ok=True)

    if downloaded_file.parent.exists():
        downloaded_file.parent.rmdir()

    print("Test cleanup completed.")
