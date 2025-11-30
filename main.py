import os
import sys
import logging
from src.etl import ETLPipeline

# --- KONFIGURACE ---
API_URL = "https://jsonplaceholder.typicode.com/users"
DB_PATH = os.path.join("data", "processed", "users.db")
TABLE_NAME = "users_raw"
LOG_FILE = "etl_run.log"


def setup_logging():
    """
    Nastaví logování do souboru i konzole.
    """
    log_format = "%(asctime)s - %(levelname)s - [%(name)s] - %(message)s"

    file_handler = logging.FileHandler(LOG_FILE, mode="w", encoding="utf-8")
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(logging.Formatter(log_format))

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(logging.Formatter(log_format))

    logging.basicConfig(level=logging.INFO, handlers=[file_handler, console_handler])


def main():
    setup_logging()
    logger = logging.getLogger(__name__)

    logger.info("🚀 --- START ETL PROCESU ---")

    try:
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    except OSError as e:
        logger.error(f"Nelze vytvořit adresář: {e}")
        sys.exit(1)

    pipeline = ETLPipeline(api_url=API_URL, db_path=DB_PATH)

    try:
        raw_data = pipeline.extract()
        clean_df = pipeline.transform(raw_data)

        # ZMĚNA: Předáváme definici primárního klíče pro Upsert logiku
        # Pokud bys měl tabulku bez PK, tenhle přístup selže - což je správně,
        # protože bez PK nemůžeš dělat deterministický update.
        pipeline.load(clean_df, TABLE_NAME, pk_column="id")

        logger.info("🏁 --- KONEC ETL PROCESU (ÚSPĚCH) ---")

    except Exception as e:
        logger.critical(f"❌ Proces selhal: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
