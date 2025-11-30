import sqlite3
import pandas as pd
import os

# Cesta k databázi
DB_PATH = os.path.join("data", "processed", "users.db")
TABLE_NAME = "users_raw"


def verify():
    if not os.path.exists(DB_PATH):
        print(f"❌ Databáze neexistuje: {DB_PATH}")
        return

    print(f"🔍 Připojuji se k DB: {DB_PATH}")

    try:
        with sqlite3.connect(DB_PATH) as conn:
            # 1. Získání seznamu tabulek
            tables = pd.read_sql(
                "SELECT name FROM sqlite_master WHERE type='table';", conn
            )
            print("\n📂 Tabulky v DB:")
            print(tables)

            # 2. Načtení dat (SELECT * FROM ...)
            print(f"\n📊 Náhled dat z '{TABLE_NAME}' (TOP 5):")
            query = f"SELECT * FROM {TABLE_NAME}"
            df = pd.read_sql(query, conn)

            print(df.head(5))

            print("\nℹ️  Datové typy (Pandas):")
            print(df.dtypes)

    except Exception as e:
        print(f"❌ Chyba: {e}")


if __name__ == "__main__":
    verify()
