"""
csv_to_db_loader.py
Validates, cleanses and loads hospital pharmacy order CSV feeds into PostgreSQL.
"""

import configparser
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import URL, bindparam, create_engine, text

# ----------------------------------------------------------------------
# PART A: Configuration, logging, directories, schema initialisation
# ----------------------------------------------------------------------

# Columns every valid feed must contain (schema gate)
REQUIRED_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code", "vials_qty",
    "unit_price", "rebate_pct", "order_date", "status",
]

# Read runtime parameters from the external config file
run_started_at = datetime.now()
project_root = Path(__file__).resolve().parents[1]
config_file = project_root / "config" / "settings.ini"
config = configparser.ConfigParser()
if not config.read(config_file):
    raise FileNotFoundError(f"Configuration file not found: {config_file}")

db = config["database"]
paths = config["paths"]
min_file_size_kb = config.getfloat("validation", "min_file_size_kb")

incoming_dir = project_root / paths["incoming_dir"]
archive_dir = project_root / paths["archive_dir"]
rejected_dir = project_root / paths["rejected_dir"]
configured_log_file = project_root / paths["log_file"]
log_file = configured_log_file.with_name(
    f"{Path(__file__).stem}_{run_started_at:%Y%m%d_%H%M%S}.log"
)
sql_init_file = project_root / paths["sql_init_file"]

# Create required directories if they do not exist yet
for folder in (incoming_dir, archive_dir, rejected_dir, configured_log_file.parent):
    folder.mkdir(parents=True, exist_ok=True)

# Log to both console and file in the required format (no print statements)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_file),
    ],
)
log = logging.getLogger(__name__)
log.info(
    "%s started at %s",
    Path(__file__).name,
    run_started_at.strftime("%d/%m/%Y %H:%M:%S"),
)
log.info("step_1: Reading configuration file started")
log.info("step_1 completed successfully: configuration loaded from %s", config_file)

# Build the SQLAlchemy engine from the config values
engine = create_engine(
    URL.create(
        "postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=config.getint("database", "port"),
        database=db["dbname"],
    )
)


def init_schema() -> None:
    """Run the DDL script inside a transaction so both tables exist before ingestion."""
    log.info("step_2: Connecting to PostgreSQL")
    ddl = sql_init_file.read_text()
    try:
        with engine.begin() as conn:  # commits on success, rolls back on error
            log.info("step_2 connection to PostgreSQL successful")
            log.info("step_2: Initializing database tables")
            conn.exec_driver_sql(ddl)
    except Exception:
        log.exception("step_2 failed: PostgreSQL connection or schema initialization")
        raise
    log.info("step_2 completed successfully: database schema ready")


# ----------------------------------------------------------------------
# Helpers: audit logging and file rejection
# ----------------------------------------------------------------------

def write_audit(conn, file_name, size_kb, status, rows_read, rows_loaded, remarks):
    """Insert one row into csv_load_audit using the given open connection."""
    conn.execute(
        text(
            """
            INSERT INTO csv_load_audit
                (file_name, file_size_kb, status, rows_read, rows_loaded, remarks)
            VALUES (:name, :size, :status, :rows_read, :rows_loaded, :remarks)
            """
        ),
        {
            "name": file_name, "size": size_kb, "status": status,
            "rows_read": rows_read, "rows_loaded": rows_loaded, "remarks": remarks,
        },
    )


def reject_file(file_path: Path, size_kb: float, remarks: str) -> None:
    """Move a bad file to data/rejected/, log a warning and write a REJECTED audit row."""
    shutil.move(str(file_path), str(rejected_dir / file_path.name))
    log.warning("REJECTED %s | %s", file_path.name, remarks)
    with engine.begin() as conn:
        write_audit(conn, file_path.name, size_kb, "REJECTED", 0, 0, remarks)


# ----------------------------------------------------------------------
# PART B: Validation gates (file size + schema)
# ----------------------------------------------------------------------

def passes_validation(file_path: Path, size_kb: float) -> bool:
    """Return True if the file clears both gates; otherwise reject it and return False."""

    log.info("step_3: File-level validation started for %s", file_path.name)
    log.info("File exists: OK")

    # Gate 1: file size (checked BEFORE reading the file into memory)
    if size_kb < min_file_size_kb:
        log.error("step_3 validation failed: file is below the minimum size")
        reject_file(file_path, size_kb, "File size below minimum KB threshold")
        return False

    # Gate 2: schema. nrows=0 reads the header only
    header_cols = pd.read_csv(file_path, nrows=0).columns.str.strip().tolist()
    missing = [c for c in REQUIRED_COLUMNS if c not in header_cols]
    if missing:
        log.error("step_3 validation failed: missing required columns: %s", ", ".join(missing))
        reject_file(file_path, size_kb, f"Missing required columns: {', '.join(missing)}")
        return False

    log.info("File size: OK (%.2f KB)", size_kb)
    log.info("Required columns: OK")
    log.info("step_3 validation successfully completed for %s", file_path.name)
    return True


# ----------------------------------------------------------------------
# PART C: Cleansing, transformation, deduplication
# ----------------------------------------------------------------------

def cleanse(df: pd.DataFrame) -> pd.DataFrame:
    """Apply the cleansing rules in the exact order given in the spec."""

    # Normalise header names in case of padded column names
    df.columns = df.columns.str.strip()

    # String normalisation: trim, uppercase, treat "" as missing
    string_cols = ["order_id", "hcp_name", "territory", "drug_code", "status"]
    for col in string_cols:
        df[col] = df[col].str.strip().str.upper().replace("", pd.NA)

    # Mandatory field integrity: drop rows missing order_id or drug_code
    before = len(df)
    df = df.dropna(subset=["order_id", "drug_code"])
    log.info("Dropped %d row(s) with missing order_id/drug_code", before - len(df))

    # Type casting and defaulting (blank rebate -> NaN -> 0.0)
    df["rebate_pct"] = pd.to_numeric(df["rebate_pct"], errors="coerce").fillna(0.0).astype(float)
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype(int)
    df["unit_price"] = pd.to_numeric(df["unit_price"]).astype(float)

    # Mixed date parsing: handles 2026-12-01 and 03/12/2026 (day first)
    df["order_date"] = pd.to_datetime(
        df["order_date"].str.strip(), format="mixed", dayfirst=True
    ).dt.date

    # Primary-key deduplication: keep the LAST occurrence of each order_id
    before = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="last")
    log.info("Removed %d duplicate row(s) by order_id", before - len(df))

    # Business calculation: net = qty * price * (1 - rebate/100), rounded to 2 dp
    df["net_amount"] = (
        df["vials_qty"] * df["unit_price"] * (1 - df["rebate_pct"] / 100.0)
    ).round(2)

    # Rename to match the destination column name
    df = df.rename(columns={"status": "order_status"})

    # Keep only columns that exist in the table (loaded_at uses its default)
    return df[[
        "order_id", "hcp_name", "territory", "drug_code", "vials_qty",
        "unit_price", "rebate_pct", "net_amount", "order_date", "order_status",
    ]]


# ----------------------------------------------------------------------
# PART D: Idempotent load, audit entry, archive
# ----------------------------------------------------------------------

def load_to_db(df: pd.DataFrame, file_path: Path, size_kb: float, rows_read: int) -> None:
    """Delete-then-insert in one transaction so re-runs never hit PK conflicts."""
    order_ids = df["order_id"].tolist()

    log.info("step_6: Loading CSV into pharma_clean_orders for %s", file_path.name)
    with engine.begin() as conn:
        # Remove existing rows for these IDs (makes the load idempotent)
        conn.execute(
            text("DELETE FROM pharma_clean_orders WHERE order_id IN :ids")
            .bindparams(bindparam("ids", expanding=True)),
            {"ids": order_ids},
        )
        # Append the cleaned records
        df.to_sql("pharma_clean_orders", con=conn, if_exists="append", index=False)
        log.info("step_6 rows inserted successfully: %d row(s)", len(df))

        log.info("step_7: Validating pharma_clean_orders table")
        loaded_count = conn.execute(
            text("SELECT COUNT(*) FROM pharma_clean_orders WHERE order_id IN :ids")
            .bindparams(bindparam("ids", expanding=True)),
            {"ids": order_ids},
        ).scalar_one()
        if loaded_count != len(df):
            raise RuntimeError(
                f"Expected {len(df)} loaded row(s), found {loaded_count}"
            )
        log.info("step_7 validation successfully completed: %d row(s) verified", loaded_count)

        # Audit row in the same transaction: data and audit commit together
        write_audit(
            conn, file_path.name, size_kb, "SUCCESS",
            rows_read, len(df),
            "Loaded successfully after cleansing and deduplication",
        )

    log.info("step_8: Archiving %s", file_path.name)
    shutil.move(str(file_path), str(archive_dir / file_path.name))
    log.info("step_8 successfully completed: %s archived", file_path.name)


# ----------------------------------------------------------------------
# Orchestration: one bad file never stops the rest
# ----------------------------------------------------------------------

def process_file(file_path: Path) -> None:
    size_kb = round(file_path.stat().st_size / 1024.0, 2)
    log.info("Processing %s (%.2f KB)", file_path.name, size_kb)

    # Validation gates: stop here if the file was rejected
    if not passes_validation(file_path, size_kb):
        return

    # Read everything as text so cleansing controls all type conversion
    log.info("step_4: Reading CSV file %s", file_path.name)
    df = pd.read_csv(file_path, dtype=str)
    rows_read = len(df)
    log.info("step_4 successfully completed: %d row(s) read", rows_read)

    log.info("step_5: Cleansing and transforming CSV data")
    df = cleanse(df)
    log.info("step_5 successfully completed: %d clean row(s)", len(df))
    load_to_db(df, file_path, size_kb, rows_read)


def main() -> None:
    log.info("Pipeline run started")
    try:
        init_schema()

        # sorted() gives a deterministic order: empty_corrupt.csv comes first
        for file_path in sorted(incoming_dir.glob("*.csv")):
            try:
                process_file(file_path)
            except Exception as exc:  # keep the pipeline alive on unexpected errors
                log.exception("Failed processing %s", file_path.name)
                # If the file is still in incoming/, divert it to rejected/
                if file_path.exists():
                    size_kb = round(file_path.stat().st_size / 1024.0, 2)
                    reject_file(file_path, size_kb, f"Processing error: {exc}"[:500])
    except Exception:
        log.exception("Pipeline run failed")
        raise
    else:
        log.info(
            "%s completed at %s",
            Path(__file__).name,
            datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
        )


if __name__ == "__main__":
    main()