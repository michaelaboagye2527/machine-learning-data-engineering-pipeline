import os

import psycopg
from dotenv import load_dotenv

load_dotenv()

supabase_url = os.getenv("SUPABASE_URL")

if not supabase_url:
    raise ValueError("SUPABASE_URL is missing from your .env file.")

try:
    with psycopg.connect(
        supabase_url,
        sslmode="require",
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database(), current_user;")
            result = cursor.fetchone()

            print("Successfully connected to Supabase!")
            print(f"Database: {result[0]}")
            print(f"User: {result[1]}")

except psycopg.Error as error:
    print(f"Database connection failed: {error}")
