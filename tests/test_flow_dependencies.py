
from pathlib import Path

import data_engineering_pipeline.flow as pipeline_flow


def test_pipeline_executes_tasks_in_order(monkeypatch):
    execution_order = []

    bronze_file = Path("bronze.json")
    silver_file = Path("silver.json")
    gold_file = Path("gold.parquet")

    # Mock database watermark
    def mock_watermark():
        execution_order.append("watermark")
        return None

    # Mock data extraction
    def mock_extract(start, end):
        execution_order.append("extract")
        assert start.isoformat() == "2026-01-01"
        assert end.isoformat() == "2026-01-05"
        return bronze_file

    # Mock Bronze-to-Silver transformation
    def mock_transform(bronze_file_path):
        execution_order.append("transform")
        assert bronze_file_path == str(bronze_file)
        return silver_file, None

    # Mock Gold dataset creation
    def mock_gold(silver_file):
        execution_order.append("gold")
        assert silver_file == Path("silver.json")
        return gold_file

    # Mock database loading
    def mock_load(silver_file, gold_file):
        execution_order.append("load")
        assert silver_file == Path("silver.json")
        assert gold_file == Path("gold.parquet")

    # Replace the actual functions with mocks
    monkeypatch.setattr(
        pipeline_flow, "get_latest_stored_date", mock_watermark
    )
    monkeypatch.setattr(
        pipeline_flow, "extract_and_save", mock_extract
    )
    monkeypatch.setattr(
        pipeline_flow, "transform_bronze_file", mock_transform
    )
    monkeypatch.setattr(
        pipeline_flow, "build_gold", mock_gold
    )
    monkeypatch.setattr(
        pipeline_flow, "load_latest_batches", mock_load
    )

    # Run the pipeline with explicit backfill dates
    pipeline_flow.traffic_crashes_pipeline(
        start="2026-01-01",
        end="2026-01-05",
    )

    # Verify that every stage ran in the correct order
    assert execution_order == [
        "watermark",
        "extract",
        "transform",
        "gold",
        "load",
    ]
