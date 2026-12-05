"""Store Silver and Gold datasets in SQLite or PostgreSQL using upserts."""

import json
import sqlite3
from datetime import date, datetime
from pathlib import Path

import polars as pl
import psycopg

import tempfile
from pathlib import Path, PurePosixPath

from data_engineering_pipeline.config import DATABASE, STORAGE_BACKEND
from data_engineering_pipeline.gold import (
    find_latest_silver_file,
    load_silver_data,
)
from data_engineering_pipeline.storage import (
    SUPABASE_PREFIX,
    download_file,
)

SILVER_TABLE = "silver_traffic_people"
GOLD_TABLE = "gold_traffic_injury"

IS_POSTGRES = str(DATABASE).startswith(("postgresql://", "postgres://"))

# Keep this for compatibility with local SQLite usage.
DATABASE_PATH = Path(DATABASE) if not IS_POSTGRES else None


def is_postgres(database: str | Path) -> bool:
    """Determine whether the configured database is PostgreSQL."""
    return str(database).startswith(("postgresql://", "postgres://"))


def connect_database(database: str | Path):
    """Connect to either SQLite or PostgreSQL."""

    if is_postgres(database):
        return psycopg.connect(str(database), sslmode="require")

    database_path = Path(database)
    database_path.parent.mkdir(parents=True, exist_ok=True)

    return sqlite3.connect(database_path)


def quote_identifier(name: str) -> str:
    """Safely quote a SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def get_latest_stored_date() -> date | None:
    """Retrieve the latest crash date stored in the Silver table."""

    if not IS_POSTGRES and not DATABASE_PATH.exists():
        return None

    connection = connect_database(DATABASE)

    try:
        if IS_POSTGRES:
            table = connection.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = current_schema()
                    AND table_name = %s
                )
                """,
                (SILVER_TABLE,),
            ).fetchone()

            if not table or not table[0]:
                return None

        else:
            table = connection.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type = 'table'
                AND name = ?
                """,
                (SILVER_TABLE,),
            ).fetchone()

            if table is None:
                return None

        result = connection.execute(
            f"""
            SELECT MAX(crash_date)
            FROM {quote_identifier(SILVER_TABLE)}
            """
        ).fetchone()

        latest_date = result[0]

        if latest_date is None:
            return None

        if isinstance(latest_date, datetime):
            return latest_date.date()

        if isinstance(latest_date, date):
            return latest_date

        return datetime.fromisoformat(str(latest_date).replace("Z", "+00:00")).date()

    finally:
        connection.close()


def sqlite_type(dtype) -> str:
    """Convert Polars data types into SQLite types."""

    name = str(dtype)

    if name.startswith(("Int", "UInt", "Boolean")):
        return "INTEGER"

    if name.startswith(("Float", "Decimal")):
        return "REAL"

    return "TEXT"


def postgres_type(dtype) -> str:
    """Convert Polars data types into PostgreSQL types."""

    name = str(dtype)

    if name.startswith("Boolean"):
        return "BOOLEAN"

    if name.startswith(("Int", "UInt")):
        return "BIGINT"

    if name.startswith("Float"):
        return "DOUBLE PRECISION"

    if name.startswith("Decimal"):
        return "NUMERIC"

    if name.startswith("Datetime"):
        return "TIMESTAMP"

    if name.startswith("Date"):
        return "DATE"

    return "TEXT"


def validate_primary_key(df: pl.DataFrame) -> None:
    """Ensure person_id is present, non-null and unique."""

    if "person_id" not in df.columns:
        raise ValueError("The DataFrame must contain person_id.")

    ids = df["person_id"].cast(pl.String)

    if ids.null_count() > 0:
        raise ValueError("person_id contains null values.")

    if df.filter(ids.str.strip_chars() == "").height:
        raise ValueError("person_id contains empty values.")

    if ids.n_unique() != df.height:
        raise ValueError("Duplicate person_id values detected.")


def ensure_table(connection, table_name: str, df: pl.DataFrame) -> None:
    """Create a table and add any missing DataFrame columns."""

    connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {quote_identifier(table_name)} (
            "person_id" TEXT PRIMARY KEY
        )
        """
    )

    if isinstance(connection, sqlite3.Connection):
        existing_columns = {
            row[1]
            for row in connection.execute(f"PRAGMA table_info({quote_identifier(table_name)})")
        }
        type_converter = sqlite_type

    else:
        existing_columns = {
            row[0]
            for row in connection.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                AND table_name = %s
                """,
                (table_name,),
            ).fetchall()
        }
        type_converter = postgres_type

    for column, dtype in df.schema.items():
        if column not in existing_columns:
            connection.execute(
                f"""
                ALTER TABLE {quote_identifier(table_name)}
                ADD COLUMN {quote_identifier(column)}
                {type_converter(dtype)}
                """
            )


def convert_value(value, postgres: bool = False):
    """Convert Python values into database-compatible values."""

    if isinstance(value, bool):
        return value if postgres else int(value)

    if isinstance(value, (datetime, date)):
        return value if postgres else value.isoformat()

    if isinstance(value, (dict, list)):
        return json.dumps(value)

    return value


def upsert_dataframe(connection, table_name: str, df: pl.DataFrame) -> None:
    """Insert new records or update existing records."""

    df = df.with_columns(pl.col("person_id").cast(pl.String))

    validate_primary_key(df)
    ensure_table(connection, table_name, df)

    columns = df.columns

    column_names = ", ".join(quote_identifier(column) for column in columns)

    postgres = not isinstance(connection, sqlite3.Connection)
    placeholder = "%s" if postgres else "?"

    placeholders = ", ".join(placeholder for _ in columns)

    update_columns = [column for column in columns if column != "person_id"]

    if update_columns:
        update_statement = ", ".join(
            f"{quote_identifier(column)} = excluded.{quote_identifier(column)}"
            for column in update_columns
        )

        conflict_action = f"DO UPDATE SET {update_statement}"

    else:
        conflict_action = "DO NOTHING"

    sql = f"""
        INSERT INTO {quote_identifier(table_name)} ({column_names})
        VALUES ({placeholders})
        ON CONFLICT ("person_id") {conflict_action}
    """

    rows = [
        tuple(convert_value(value, postgres=postgres) for value in row) for row in df.iter_rows()
    ]

    cursor = connection.cursor()

    try:
        cursor.executemany(sql, rows)
    finally:
        cursor.close()

    print(f"Upserted {len(rows)} records into {table_name}.")


def find_latest_gold_file(
    gold_dir: Path = Path("data/gold"),
) -> Path:
    """Find the most recently modified Gold Parquet file."""

    if not gold_dir.exists():
        raise FileNotFoundError(f"Gold directory does not exist: {gold_dir.resolve()}")

    files = list(gold_dir.rglob("*.parquet"))

    if not files:
        raise FileNotFoundError(f"No Gold Parquet files found inside {gold_dir.resolve()}")

    return max(files, key=lambda file: file.stat().st_mtime)


def save_to_database(
    silver_df: pl.DataFrame,
    gold_df: pl.DataFrame,
    db_path: str | Path | None = None,
) -> None:
    """Save Silver and Gold datasets atomically in one transaction."""

    database = db_path if db_path is not None else DATABASE

    silver_df = silver_df.with_columns(pl.col("person_id").cast(pl.String))

    gold_df = gold_df.with_columns(pl.col("person_id").cast(pl.String))

    connection = connect_database(database)

    try:
        if isinstance(connection, sqlite3.Connection):
            connection.execute("BEGIN")

            upsert_dataframe(
                connection,
                SILVER_TABLE,
                silver_df,
            )

            upsert_dataframe(
                connection,
                GOLD_TABLE,
                gold_df,
            )

            connection.commit()

        else:
            with connection.transaction():
                upsert_dataframe(
                    connection,
                    SILVER_TABLE,
                    silver_df,
                )

                upsert_dataframe(
                    connection,
                    GOLD_TABLE,
                    gold_df,
                )

        print("Both datasets saved successfully.")

    except Exception:
        if isinstance(connection, sqlite3.Connection):
            connection.rollback()

        print("Database transaction failed. Changes rolled back.")
        raise

    finally:
        connection.close()


def load_latest_batches(
    silver_file: str | Path | None = None,
    gold_file: str | Path | None = None,
) -> None:
    """Load Silver and Gold files locally or from Supabase into the database."""

    if STORAGE_BACKEND == "supabase":
        if silver_file is None or gold_file is None:
            raise ValueError(
                "Both Silver and Gold file references must be provided "
                "when using Supabase Storage."
            )

    else:
        silver_file = (
            Path(silver_file)
            if silver_file is not None
            else find_latest_silver_file()
        )

        gold_file = (
            Path(gold_file)
            if gold_file is not None
            else find_latest_gold_file()
        )

    silver_ref = str(silver_file)
    gold_ref = str(gold_file)

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        # Download Silver if it is stored in Supabase.
        if silver_ref.startswith(SUPABASE_PREFIX):
            silver_object = silver_ref.removeprefix(SUPABASE_PREFIX)

            local_silver = download_file(
                silver_ref,
                temp_path / "silver" / PurePosixPath(silver_object).name,
            )
        else:
            local_silver = Path(silver_ref)

        # Download Gold if it is stored in Supabase.
        if gold_ref.startswith(SUPABASE_PREFIX):
            gold_object = gold_ref.removeprefix(SUPABASE_PREFIX)

            local_gold = download_file(
                gold_ref,
                temp_path / "gold" / PurePosixPath(gold_object).name,
            )
        else:
            local_gold = Path(gold_ref)

        # Confirm both files exist before reading them.
        if not local_silver.is_file():
            raise FileNotFoundError(f"Silver file not found: {silver_ref}")

        if not local_gold.is_file():
            raise FileNotFoundError(f"Gold file not found: {gold_ref}")

        print(f"Silver source: {silver_ref}")
        print(f"Gold source: {gold_ref}")

        # Load both datasets into memory.
        silver_df = load_silver_data(local_silver)
        gold_df = pl.read_parquet(local_gold)

        print(f"Silver records: {silver_df.height}")
        print(f"Gold records: {gold_df.height}")

        # Save both datasets using the existing database transaction.
        save_to_database(silver_df, gold_df)


if __name__ == "__main__":
    load_latest_batches()
