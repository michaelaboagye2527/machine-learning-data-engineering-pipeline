
"""Live end-to-end integration test for Supabase Storage and PostgreSQL."""

import os
from pathlib import Path

import polars as pl
import pytest

from data_engineering_pipeline.config import (
    DATABASE,
    IS_POSTGRES,
    STORAGE_BACKEND,
)
from data_engineering_pipeline.database import (
    GOLD_TABLE,
    SILVER_TABLE,
    connect_database,
    load_latest_batches,
)
from data_engineering_pipeline.extract import save_bronze
from data_engineering_pipeline.gold import build_gold
from data_engineering_pipeline.storage import (
    delete_file,
    download_file,
)
from data_engineering_pipeline.transform import transform_bronze_file


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_LIVE_INTEGRATION") != "1"
    or STORAGE_BACKEND != "supabase"
    or not IS_POSTGRES,
    reason=(
        "Set RUN_LIVE_INTEGRATION=1 and configure Supabase "
        "Storage and PostgreSQL to run this test."
    ),
)


def test_live_supabase_pipeline(tmp_path: Path):
    """Test Bronze, Silver, Gold and PostgreSQL against live services."""

    test_ids = [
        "E2E_TEST_001",
        "E2E_TEST_REJECTED",
    ]

    # One valid record and one deliberately invalid record.
    payload = [
        {
            "person_id": "E2E_TEST_001",
            "crash_record_id": "E2E_CRASH_001",
            "crash_date": "2026-11-20T10:30:00",
            "age": 35,
            "person_type": "DRIVER",
            "injury_classification": "FATAL",
            "safety_equipment": "SAFETY BELT USED",
            "airbag_deployed": "DEPLOYED",
            "ejection": "NONE",
            "driver_action": "NONE",
            "driver_vision": "NOT OBSCURED",
            "physical_condition": "NORMAL",
            "bac_result": "TEST NOT OFFERED",
            "bac_result_value": None,
        },
        {
            "person_id": "E2E_TEST_REJECTED",
            "crash_record_id": "E2E_CRASH_REJECTED",
            "crash_date": "2026-11-20T11:30:00",
            "age": 150,
            "person_type": "DRIVER",
            "injury_classification": "FATAL",
        },
    ]

    uploaded_refs = []
    database_load_attempted = False

    try:
        # 1. Bronze: upload raw API-style payload to Supabase.
        bronze_ref = save_bronze(payload)
        uploaded_refs.append(bronze_ref)

        assert str(bronze_ref).startswith("supabase://")

        # Confirm that the uploaded Bronze object is downloadable.
        bronze_copy = download_file(
            bronze_ref,
            tmp_path / "bronze.json",
        )
        assert bronze_copy.is_file()

        # 2. Silver and Quarantine: transform the Bronze object.
        silver_ref, quarantine_ref = transform_bronze_file(bronze_ref)

        uploaded_refs.append(silver_ref)

        assert str(silver_ref).startswith("supabase://")
        assert quarantine_ref is not None
        uploaded_refs.append(quarantine_ref)

        silver_copy = download_file(
            silver_ref,
            tmp_path / "silver.json",
        )
        quarantine_copy = download_file(
            quarantine_ref,
            tmp_path / "quarantine.json",
        )

        assert silver_copy.is_file()
        assert quarantine_copy.is_file()

        # 3. Gold: build Parquet from the Silver object.
        gold_ref = build_gold(silver_file=silver_ref)
        uploaded_refs.append(gold_ref)

        assert str(gold_ref).startswith("supabase://")

        gold_copy = download_file(
            gold_ref,
            tmp_path / "gold.parquet",
        )
        assert gold_copy.is_file()

        gold_df = pl.read_parquet(gold_copy)
        assert gold_df.height == 1
        assert gold_df["person_id"].to_list() == ["E2E_TEST_001"]

        # 4. Database: load Silver and Gold into PostgreSQL.
        database_load_attempted = True

        load_latest_batches(
            silver_file=silver_ref,
            gold_file=gold_ref,
        )

        # 5. Verify the records reached PostgreSQL.
        connection = connect_database(DATABASE)

        try:
            silver_result = connection.execute(
                f"""
                SELECT COUNT(*)
                FROM "{SILVER_TABLE}"
                WHERE person_id = %s
                """,
                ("E2E_TEST_001",),
            ).fetchone()[0]

            gold_result = connection.execute(
                f"""
                SELECT COUNT(*)
                FROM "{GOLD_TABLE}"
                WHERE person_id = %s
                """,
                ("E2E_TEST_001",),
            ).fetchone()[0]

            assert silver_result == 1
            assert gold_result == 1

        finally:
            connection.close()

    finally:
        # 6. Remove only this test's PostgreSQL records.
        if database_load_attempted:
            connection = connect_database(DATABASE)

            try:
                for table_name in (GOLD_TABLE, SILVER_TABLE):
                    table_exists = connection.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM information_schema.tables
                            WHERE table_schema = current_schema()
                            AND table_name = %s
                        )
                        """,
                        (table_name,),
                    ).fetchone()[0]

                    if table_exists:
                        connection.execute(
                            f'DELETE FROM "{table_name}" '
                            "WHERE person_id = ANY(%s)",
                            (test_ids,),
                        )

                connection.commit()

            except Exception:
                connection.rollback()
                raise

            finally:
                connection.close()

        # 7. Delete only the objects created by this test.
        for file_ref in reversed(uploaded_refs):
            delete_file(file_ref)
