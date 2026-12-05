import polars as pl
import pytest

from data_engineering_pipeline.config import DATABASE, IS_POSTGRES
from data_engineering_pipeline.database import connect_database, save_to_database


@pytest.mark.skipif(
    not IS_POSTGRES,
    reason="PostgreSQL integration test requires DATABASE_URL.",
)
def test_supabase_postgres_persistence():
    """Verify PostgreSQL table creation, insertion, upsert, and cleanup."""

    person_ids = ("PG_TEST_001", "PG_TEST_002")

    silver_df = pl.DataFrame(
        {
            "person_id": list(person_ids),
            "crash_record_id": ["CRASH_TEST_001", "CRASH_TEST_002"],
            "crash_date": [
                "2026-11-20T10:30:00",
                "2026-11-21T14:45:00",
            ],
            "age": [25, 42],
            "person_type": ["DRIVER", "PEDESTRIAN"],
        }
    )

    gold_df = pl.DataFrame(
        {
            "person_id": list(person_ids),
            "age": [25.0, 42.0],
            "serious_injury": [1, 0],
            "crash_record_id": ["CRASH_TEST_001", "CRASH_TEST_002"],
            "audit_sex": ["MALE", "FEMALE"],
        }
    )

    connection = connect_database(DATABASE)

    try:
        # First write: insert two records.
        save_to_database(silver_df, gold_df)

        # Second write: update one existing Gold record.
        updated_gold_df = gold_df.with_columns(
            pl.when(pl.col("person_id") == "PG_TEST_001")
            .then(0)
            .otherwise(pl.col("serious_injury"))
            .alias("serious_injury")
        )

        save_to_database(silver_df, updated_gold_df)

        # Verify Silver records.
        silver_count = connection.execute(
            """
            SELECT COUNT(*)
            FROM silver_traffic_people
            WHERE person_id IN ('PG_TEST_001', 'PG_TEST_002')
            """
        ).fetchone()[0]

        # Verify updated Gold records.
        gold_results = connection.execute(
            """
            SELECT person_id, serious_injury
            FROM gold_traffic_injury
            WHERE person_id IN ('PG_TEST_001', 'PG_TEST_002')
            ORDER BY person_id
            """
        ).fetchall()

        assert silver_count == 2
        assert gold_results == [
            ("PG_TEST_001", 0),
            ("PG_TEST_002", 0),
        ]

    finally:
        try:
            connection.execute(
                """
                DELETE FROM gold_traffic_injury
                WHERE person_id IN ('PG_TEST_001', 'PG_TEST_002')
                """
            )
            connection.execute(
                """
                DELETE FROM silver_traffic_people
                WHERE person_id IN ('PG_TEST_001', 'PG_TEST_002')
                """
            )
            connection.commit()
        finally:
            connection.close()
