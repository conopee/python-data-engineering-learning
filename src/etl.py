import logging
import sqlite3
from typing import List, Dict, Any
import pandas as pd
import requests

# Inicializace loggeru
logger = logging.getLogger(__name__)


class ETLPipeline:
    def __init__(self, api_url: str, db_path: str):
        """
        Inicializace pipeline.
        :param api_url: URL endpointu, odkud stahujeme data.
        :param db_path: Cesta k SQLite databázi.
        """
        self.api_url = api_url
        self.db_path = db_path

    def extract(self) -> List[Dict[str, Any]]:
        """
        Krok 1: Stáhne data z API.
        """
        logger.info(f"Extract: Zahajuji stahování dat z {self.api_url}")
        try:
            response = requests.get(self.api_url)
            response.raise_for_status()
            data = response.json()
            logger.info(f"Extract: Staženo {len(data)} záznamů.")
            return data
        except requests.exceptions.RequestException as e:
            logger.error(f"Extract Error: Kritická chyba při stahování: {e}")
            raise

    def transform(self, raw_data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Krok 2: Převede JSON na DataFrame a vyčistí data.
        """
        logger.info("Transform: Zahajuji transformaci dat")
        df = pd.DataFrame(raw_data)

        wanted_columns = ["id", "name", "username", "email", "phone", "website"]
        available_columns = [col for col in wanted_columns if col in df.columns]
        df_clean = df[available_columns].copy()

        if "id" in df_clean.columns:
            df_clean["id"] = df_clean["id"].astype(int)

        for col in ["name", "email"]:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str).str.strip()

        logger.info(f"Transform: Hotovo. Rozměry datasetu: {df_clean.shape}")
        return df_clean

    def load(self, df: pd.DataFrame, table_name: str, pk_column: str = "id") -> None:
        """
        Krok 3: Nahraje data do SQLite pomocí techniky "Staging Table" (Upsert).

        Logika pro SQL experty:
        1. CREATE OR REPLACE staging table (df -> staging).
        2. CREATE TABLE IF NOT EXISTS target (kopie struktury staging).
        3. DELETE FROM target WHERE id IN (SELECT id FROM staging) -- Odstraníme staré verze řádků.
        4. INSERT INTO target SELECT * FROM staging -- Vložíme nové verze řádků.
        5. DROP staging.
        """
        logger.info(
            f"Load: Spouštím UPSERT do tabulky '{table_name}' (PK: {pk_column})"
        )

        if df.empty:
            logger.warning("Load: DataFrame je prázdný, přeskakuji zápis.")
            return

        staging_table = f"{table_name}_staging"

        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()

                # 1. Load do Staging (Pandas to_sql s if_exists='replace' udělá DROP + CREATE)
                # Toto je rychlé, protože staging tabulka je prázdná/nová.
                df.to_sql(staging_table, conn, if_exists="replace", index=False)

                # 2. Zajištění existence cílové tabulky
                # SQL trik: Vytvoří prázdnou tabulku podle struktury staging, jen pokud neexistuje.
                # WHERE 1=0 zajistí, že se zkopíruje jen schéma, ne data.
                cursor.execute(
                    f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM {staging_table} WHERE 1=0"
                )

                # 3. Transakce: DELETE (Existing)
                # Smažeme z cílové tabulky vše, co má ID shodné s daty ve stagingu.
                # Tím se zbavíme starých záznamů, které chceme aktualizovat.
                query_delete = f"DELETE FROM {table_name} WHERE {pk_column} IN (SELECT {pk_column} FROM {staging_table})"
                cursor.execute(query_delete)
                deleted_rows = cursor.rowcount

                # 4. Transakce: INSERT (New/Updated)
                # Vložíme vše ze stagingu do cílové tabulky.
                query_insert = f"INSERT INTO {table_name} SELECT * FROM {staging_table}"
                cursor.execute(query_insert)
                inserted_rows = cursor.rowcount

                # 5. Cleanup - úklid po sobě
                cursor.execute(f"DROP TABLE {staging_table}")

                # Potvrzení transakce (explicitní commit je u SQLite DML operací jistota)
                conn.commit()

            logger.info(
                f"Load: ✅ Upsert dokončen. Aktualizováno (smazáno): {deleted_rows}, Vloženo: {inserted_rows}."
            )

        except Exception as e:
            logger.error(f"Load Error: Chyba při ukládání do DB: {e}")
            # V případě chyby se kontext manažer (with) postará o rollback, pokud to driver podporuje,
            # ale my chybu vyhazujeme výš, aby o ní věděl main.py.
            raise
