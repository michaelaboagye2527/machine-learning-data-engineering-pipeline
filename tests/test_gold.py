
import json

import polars as pl

import data_engineering_pipeline.gold as gold


def create_silver_file(path):
    """Create a small Silver dataset for testing."""

    records = [
        {
            "person_id": "TEST_001",
            "injury_classification": "FATAL",
            "crash_record_id": "CRASH_001",
            "crash_date": "2023-06-15T10:30:00",
            "age": "35",
            "person_type": "DRIVER",
            "sex": "MALE",
        },
        {
            "person_id": "TEST_002",
            "injury_classification": "NONINCAPACITATING INJURY",
            "crash_record_id": "CRASH_002",
            "crash_date": "2023-06-16T21:00:00",
            "age": "25",
            "person_type": "PASSENGER",
            "sex": "FEMALE",
        },
    ]

    path.write_text(
        json.dumps(records),
        encoding="utf-8",
    )

    return path


def test_build_gold_from_local_silver(tmp_path, monkeypatch):
    """Gold should produce a Parquet file from local Silver JSON."""

    monkeypatch.setattr(gold, "STORAGE_BACKEND", "local")

    silver_file = create_silver_file(tmp_path / "silver.json")

    result = gold.build_gold(
        silver_file=silver_file,
        gold_dir=tmp_path / "gold",
    )

    assert result.is_file()
    assert result.suffix == ".parquet"

    gold_df = pl.read_parquet(result)

    assert gold_df.height == 2
    assert gold_df["serious_injury"].to_list() == [1, 0]
    assert "age_group" in gold_df.columns
    assert "crash_time_period" in gold_df.columns


def test_build_gold_from_supabase_reference(tmp_path, monkeypatch):
    """Gold should download Silver and upload the resulting Parquet."""

    monkeypatch.setattr(gold, "STORAGE_BACKEND", "supabase")

    silver_file = create_silver_file(tmp_path / "silver.json")

    def mock_download(file_ref, destination_path):
        return silver_file

    uploaded = {}

    def mock_upload(source_path, object_path):
        assert source_path.is_file()
        assert source_path.suffix == ".parquet"

        uploaded["object_path"] = object_path

        return f"supabase://{object_path}"

    monkeypatch.setattr(gold, "download_file", mock_download)
    monkeypatch.setattr(gold, "upload_file", mock_upload)

    result = gold.build_gold(
        silver_file="supabase://silver/test/silver.json",
    )

    assert result.startswith("supabase://")
    assert uploaded["object_path"].startswith("gold/ingest_date=")
    assert uploaded["object_path"].endswith(
        "traffic_injury_prediction.parquet"
    )
