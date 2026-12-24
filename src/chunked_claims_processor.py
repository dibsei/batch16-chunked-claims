######################################################################
#                                                                    #
#  Project Name  : Batch 16 Python Task 8                            #
#  File Name     : chunked_claims_processor.py                       #
#  Author        : Dibya Dyuti Bhalla                                #
#  Created Date  : 24-12-2026                                        #
#  Modified By   : Dibya Dyuti Bhalla                                #
#  Modified Date : 24-12-2026                                        #
#  Version       : 1.0                                               #
#  Language      : Python 3.10+                                      #
#  Database      : PostgreSQL                                        #
#                                                                    #
#  Description   : Processes large prescription claim files using   #
#                  generators, incremental quarantine and running   #
#                  aggregation within bounded memory limits.        #
#                                                                    #
######################################################################

# Pseudocode:
# 1. Start logging, load configuration, and prepare directories.
# 2. Connect to PostgreSQL and initialize the staging table.
# 3. Reset the quarantine output and stream the input CSV in chunks.
# 4. Clean and validate claims, writing rejected rows with their reasons.
# 5. Calculate gross and net sales and aggregate by territory and drug code.
# 6. Reconcile claim counts and validate the final summary.
# 7. Replace and verify the PostgreSQL summary in one transaction.
# 8. Log runtime and peak memory, release database resources, and log the end.

import configparser
import logging
import sys
import time
import tracemalloc

from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


base_dir = Path(__file__).resolve().parent.parent

script_name = Path(__file__).name

EXPECTED_SOURCE_ROWS = 250000

SOURCE_COLUMNS = [
    "claim_id",
    "drug_code",
    "territory",
    "vials_qty",
    "unit_price_usd",
    "rebate_pct",
    "claim_date",
]

SUMMARY_COLUMNS = [
    "territory",
    "drug_code",
    "claim_count",
    "total_vials",
    "gross_sales_usd",
    "net_sales_usd",
]


def resolve_path(path_value):
    """Resolve configured paths against the project root."""

    path = Path(path_value)

    if path.is_absolute():
        return path

    return base_dir / path


def load_config():
    """Read application configuration."""

    config_path = (
        base_dir / "config" / "settings.ini"
    )

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration not found: {config_path}"
        )

    config = configparser.ConfigParser(
        interpolation=None
    )

    config.read(
        config_path,
        encoding="utf-8",
    )

    required_sections = [
        "database",
        "paths",
        "processing",
    ]

    for section in required_sections:
        if section not in config:
            raise KeyError(
                f"Missing configuration section: {section}"
            )

    return config


def setup_directories(config):
    """Create operational directories."""

    paths = config["paths"]

    directories = [
        resolve_path(
            paths.get(
                "input_csv",
                "data/incoming/wholesaler_claims_250k.csv",
            )
        ).parent,

        resolve_path(
            paths.get(
                "quarantine_csv",
                "output/quarantined_claims.csv",
            )
        ).parent,

        resolve_path(
            paths.get(
                "log_file",
                "logs/chunked_processor.log",
            )
        ).parent,
    ]

    for directory in directories:
        directory.mkdir(
            parents=True,
            exist_ok=True,
        )


def setup_logging(log_file):
    """Configure terminal and persistent file logging."""

    log_path = resolve_path(log_file)

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),

            logging.FileHandler(
                log_path,
                mode="a",
                encoding="utf-8",
            ),
        ],
        force=True,
    )


def configured_log_file():
    """Find the configured log path before full validation."""

    config = configparser.ConfigParser(
        interpolation=None
    )

    try:
        config.read(
            base_dir / "config" / "settings.ini",
            encoding="utf-8",
        )

        return config.get(
            "paths",
            "log_file",
            fallback="logs/chunked_processor.log",
        )

    except (configparser.Error, OSError):
        return "logs/chunked_processor.log"


def execution_timestamp():
    """Return a timestamp in the required log format."""

    return datetime.now().strftime(
        "%d/%m/%Y %H:%M:%S"
    )


@contextmanager
def logged_step(step_number, description):
    """Log the start, success, and failure of one major step."""

    logging.info(
        "step_%s: %s started.",
        step_number,
        description,
    )

    try:
        yield

    except Exception:
        logging.exception(
            "step_%s failed with exception details.",
            step_number,
        )
        raise

    logging.info(
        "step_%s completed successfully.",
        step_number,
    )


def create_database_engine(config):
    """Create and test the PostgreSQL connection."""

    database = config["database"]

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=database["user"],
        password=database["password"],
        host=database.get(
            "host",
            "localhost",
        ),
        port=database.getint(
            "port",
            fallback=5432,
        ),
        database=database["dbname"],
    )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    try:
        with engine.connect() as connection:
            connection.execute(
                text("select 1")
            )

    except Exception:
        engine.dispose()
        raise

    logging.info(
        "PostgreSQL connection established."
    )

    return engine


def initialize_database(engine, sql_file):
    """Initialize the summary staging table."""

    sql_path = resolve_path(sql_file)

    if not sql_path.exists():
        raise FileNotFoundError(
            f"SQL file not found: {sql_path}"
        )

    sql_script = sql_path.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            sql_script
        )

    logging.info(
        "Claims summary table initialized."
    )


def stream_claims_chunks(
    csv_path: Path,
    chunk_size: int,
):
    """Yield one CSV chunk at a time."""

    if not csv_path.exists():
        raise FileNotFoundError(
            f"Input file not found: {csv_path}"
        )

    with pd.read_csv(
        csv_path,
        chunksize=chunk_size,
        dtype={
            "claim_id": "string",
            "drug_code": "string",
            "territory": "string",
            "claim_date": "string",
        },
    ) as reader:

        for chunk_index, chunk_df in enumerate(
            reader,
            start=1,
        ):
            yield chunk_index, chunk_df


def validate_chunk_schema(chunk_df):
    """Check that all required source columns exist."""

    missing_columns = (
        set(SOURCE_COLUMNS)
        - set(chunk_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Missing required columns: "
            f"{sorted(missing_columns)}"
        )


def prepare_quarantine_file(output_path):
    """Remove quarantine data from previous runs."""

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    if output_path.exists():
        output_path.unlink()

        logging.info(
            "Previous quarantine file removed."
        )


def clean_chunk(chunk_df):
    """Normalize text and convert numeric fields."""

    for column in [
        "territory",
        "drug_code",
    ]:
        chunk_df[column] = (
            chunk_df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    quantity = pd.to_numeric(
        chunk_df["vials_qty"],
        errors="raise",
    )

    if quantity.isna().any():
        raise ValueError(
            "Missing vial quantity detected."
        )

    if (quantity % 1 != 0).any():
        raise ValueError(
            "Non-integer vial quantity detected."
        )

    chunk_df["vials_qty"] = (
        quantity.astype("int64")
    )

    chunk_df["unit_price_usd"] = (
        pd.to_numeric(
            chunk_df["unit_price_usd"],
            errors="raise",
        ).astype("float64")
    )

    if (
        chunk_df["unit_price_usd"].isna().any()
        or (chunk_df["unit_price_usd"] < 0).any()
    ):
        raise ValueError(
            "Missing or negative unit price detected."
        )

    rebate_values = (
        chunk_df["rebate_pct"]
        .replace(
            r"^\s*$",
            pd.NA,
            regex=True,
        )
    )

    chunk_df["rebate_pct"] = (
        pd.to_numeric(
            rebate_values,
            errors="raise",
        )
        .fillna(0.00)
        .astype("float64")
    )

    return chunk_df


def validate_business_rules(
    chunk_df,
    maximum_rebate,
    valid_territories,
):
    """Assign exactly one rejection reason."""

    chunk_df["rejection_reason"] = ""

    invalid_quantity = (
        chunk_df["vials_qty"] <= 0
    )

    chunk_df.loc[
        invalid_quantity,
        "rejection_reason",
    ] = "INVALID_QTY"

    invalid_rebate = (
        (chunk_df["rebate_pct"] < 0)
        |
        (
            chunk_df["rebate_pct"]
            > maximum_rebate
        )
    )

    chunk_df.loc[
        invalid_rebate
        & (
            chunk_df["rejection_reason"]
            == ""
        ),
        "rejection_reason",
    ] = "REBATE_OUT_OF_RANGE"

    invalid_territory = (
        ~chunk_df["territory"].isin(
            valid_territories
        )
    )

    chunk_df.loc[
        invalid_territory
        & (
            chunk_df["rejection_reason"]
            == ""
        ),
        "rejection_reason",
    ] = "INVALID_TERRITORY"

    return chunk_df


def partition_chunk(chunk_df):
    """Separate valid and rejected claims."""

    valid_df = chunk_df[
        chunk_df["rejection_reason"] == ""
    ].copy()

    quarantine_df = chunk_df[
        chunk_df["rejection_reason"] != ""
    ].copy()

    return valid_df, quarantine_df


def append_quarantine(
    quarantine_df,
    output_path,
    first_write,
):
    """Append rejected records directly to disk."""

    if quarantine_df.empty:
        return first_write

    quarantine_df.to_csv(
        output_path,
        mode="a",
        header=first_write,
        index=False,
        encoding="utf-8",
    )

    return False


def calculate_sales(valid_df):
    """Calculate gross and net commercial sales."""

    valid_df["gross_sales_usd"] = (
        valid_df["vials_qty"]
        * valid_df["unit_price_usd"]
    )

    valid_df["net_sales_usd"] = (
        valid_df["gross_sales_usd"]
        * (
            1
            - valid_df["rebate_pct"] / 100.0
        )
    )

    return valid_df


def aggregate_chunk(valid_df):
    """Aggregate sales by territory and drug code."""

    chunk_summary = (
        valid_df.groupby(
            ["territory", "drug_code"],
            as_index=False,
        )
        .agg(
            claim_count=(
                "claim_id",
                "size",
            ),

            total_vials=(
                "vials_qty",
                "sum",
            ),

            gross_sales_usd=(
                "gross_sales_usd",
                "sum",
            ),

            net_sales_usd=(
                "net_sales_usd",
                "sum",
            ),
        )
    )

    return chunk_summary


def update_running_summary(
    running_summary,
    chunk_summary,
):
    """Merge chunk aggregates into persistent summary state."""

    for row in chunk_summary.itertuples(
        index=False
    ):
        key = (
            row.territory,
            row.drug_code,
        )

        if key not in running_summary:
            running_summary[key] = {
                "claim_count": 0,
                "total_vials": 0,
                "gross_sales_usd": 0.0,
                "net_sales_usd": 0.0,
            }

        running_summary[key][
            "claim_count"
        ] += int(row.claim_count)

        running_summary[key][
            "total_vials"
        ] += int(row.total_vials)

        running_summary[key][
            "gross_sales_usd"
        ] += float(row.gross_sales_usd)

        running_summary[key][
            "net_sales_usd"
        ] += float(row.net_sales_usd)


def create_summary_dataframe(
    running_summary,
):
    """Convert accumulated totals into a DataFrame."""

    records = []

    for key, metrics in running_summary.items():

        territory, drug_code = key

        records.append({
            "territory": territory,
            "drug_code": drug_code,

            "claim_count":
                metrics["claim_count"],

            "total_vials":
                metrics["total_vials"],

            "gross_sales_usd":
                round(
                    metrics["gross_sales_usd"],
                    2,
                ),

            "net_sales_usd":
                round(
                    metrics["net_sales_usd"],
                    2,
                ),
        })

    summary_df = pd.DataFrame(
        records,
        columns=SUMMARY_COLUMNS,
    )

    summary_df = (
        summary_df.sort_values(
            ["territory", "drug_code"]
        )
        .reset_index(drop=True)
    )

    return summary_df


def verify_reconciliation(
    total_source_rows,
    total_valid_rows,
    total_quarantined_rows,
    summary_df,
):
    """Verify that every source record is accounted for."""

    accounted_rows = (
        total_valid_rows
        + total_quarantined_rows
    )

    if total_source_rows != accounted_rows:
        raise RuntimeError(
            "Source reconciliation failed."
        )

    aggregated_claim_count = int(
        summary_df["claim_count"].sum()
    )

    if aggregated_claim_count != total_valid_rows:
        raise RuntimeError(
            "Aggregated claim count does not "
            "match the valid record count."
        )

    if len(summary_df) > 20:
        raise RuntimeError(
            "Summary contains more than 20 groups."
        )

    if (
        summary_df["gross_sales_usd"]
        < summary_df["net_sales_usd"]
    ).any():
        raise RuntimeError(
            "Gross sales cannot be lower than net sales."
        )

    logging.info(
        "Status: BALANCED | Total: %s | "
        "Valid: %s | Quarantined: %s",
        total_source_rows,
        total_valid_rows,
        total_quarantined_rows,
    )

    logging.info(
        "Aggregated claim count verified: %s",
        aggregated_claim_count,
    )


def load_summary_to_database(
    engine,
    summary_df,
    expected_valid_rows,
):
    """Transactionally replace and verify summary data."""

    with engine.begin() as connection:

        connection.execute(
            text(
                "truncate table "
                "stg_claims_territory_summary"
            )
        )

        if not summary_df.empty:

            summary_df.to_sql(
                name="stg_claims_territory_summary",
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
            )

        result = connection.execute(
            text("""
                select
                    count(*) as summary_rows,
                    coalesce(
                        sum(claim_count), 0
                    ) as total_claims,
                    coalesce(
                        sum(total_vials), 0
                    ) as total_vials,
                    coalesce(
                        sum(gross_sales_usd), 0
                    ) as total_gross,
                    coalesce(
                        sum(net_sales_usd), 0
                    ) as total_net
                from stg_claims_territory_summary
            """)
        ).mappings().one()

        if result["summary_rows"] != len(summary_df):
            raise RuntimeError(
                "Database summary row count mismatch."
            )

        if result["total_claims"] != expected_valid_rows:
            raise RuntimeError(
                "Database claim count mismatch."
            )

        invalid_sales_count = connection.execute(
            text("""
                select count(*)
                from stg_claims_territory_summary
                where gross_sales_usd < net_sales_usd
            """)
        ).scalar_one()

        if invalid_sales_count != 0:
            raise RuntimeError(
                "Database sales integrity check failed."
            )

    logging.info(
        "Database verification | "
        "Summary rows: %s | "
        "Claims: %s | "
        "Vials: %s | "
        "Gross: %.2f | "
        "Net: %.2f",
        result["summary_rows"],
        result["total_claims"],
        result["total_vials"],
        result["total_gross"],
        result["total_net"],
    )


def process_claims(config, engine):
    """Execute memory-safe chunked processing."""

    paths = config["paths"]

    processing = config["processing"]

    csv_path = resolve_path(
        paths.get(
            "input_csv",
            "data/incoming/wholesaler_claims_250k.csv",
        )
    )

    quarantine_path = resolve_path(
        paths.get(
            "quarantine_csv",
            "output/quarantined_claims.csv",
        )
    )

    chunk_size = processing.getint(
        "chunk_size",
        fallback=10000,
    )

    maximum_rebate = processing.getfloat(
        "max_rebate_pct",
        fallback=25.0,
    )

    valid_territories = {
        territory.strip().upper()

        for territory in processing.get(
            "valid_territories",
            "NORTH,SOUTH,EAST,WEST",
        ).split(",")

        if territory.strip()
    }

    if chunk_size <= 0:
        raise ValueError(
            "Chunk size must be positive."
        )

    if not 0 <= maximum_rebate <= 100:
        raise ValueError(
            "Invalid maximum rebate configuration."
        )

    if not valid_territories:
        raise ValueError(
            "No valid territories configured."
        )

    if not csv_path.exists():
        raise FileNotFoundError(
            f"Input file not found: {csv_path}"
        )

    expected_chunks = (
        EXPECTED_SOURCE_ROWS + chunk_size - 1
    ) // chunk_size

    prepare_quarantine_file(
        quarantine_path
    )

    running_summary = {}

    first_write = True

    total_source_rows = 0
    total_valid_rows = 0
    total_quarantined_rows = 0

    for chunk_index, chunk_df in (
        stream_claims_chunks(
            csv_path,
            chunk_size,
        )
    ):
        validate_chunk_schema(chunk_df)

        chunk_row_count = len(chunk_df)

        total_source_rows += chunk_row_count

        chunk_df = clean_chunk(
            chunk_df
        )

        chunk_df = validate_business_rules(
            chunk_df,
            maximum_rebate,
            valid_territories,
        )

        valid_df, quarantine_df = (
            partition_chunk(chunk_df)
        )

        valid_count = len(valid_df)

        quarantine_count = len(
            quarantine_df
        )

        total_valid_rows += valid_count

        total_quarantined_rows += (
            quarantine_count
        )

        first_write = append_quarantine(
            quarantine_df,
            quarantine_path,
            first_write,
        )

        valid_df = calculate_sales(
            valid_df
        )

        chunk_summary = aggregate_chunk(
            valid_df
        )

        update_running_summary(
            running_summary,
            chunk_summary,
        )

        logging.info(
            "Chunk %s/%s | rows=%s | "
            "valid=%s | quarantined=%s",
            chunk_index,
            expected_chunks,
            chunk_row_count,
            valid_count,
            quarantine_count,
        )

        # Release references to processed DataFrames.
        del chunk_df
        del valid_df
        del quarantine_df
        del chunk_summary

    # Ensure an empty quarantine still has a header.
    if first_write:
        pd.DataFrame(
            columns=SOURCE_COLUMNS + [
                "rejection_reason"
            ]
        ).to_csv(
            quarantine_path,
            index=False,
            encoding="utf-8",
        )

    if total_source_rows != EXPECTED_SOURCE_ROWS:
        raise RuntimeError(
            f"Expected {EXPECTED_SOURCE_ROWS} source rows, "
            f"found {total_source_rows}."
        )

    summary_df = create_summary_dataframe(
        running_summary
    )

    verify_reconciliation(
        total_source_rows,
        total_valid_rows,
        total_quarantined_rows,
        summary_df,
    )

    load_summary_to_database(
        engine,
        summary_df,
        total_valid_rows,
    )

    logging.info(
        "Final summary groups: %s",
        len(summary_df),
    )

    logging.info(
        "Quarantine output: %s",
        quarantine_path,
    )


def main():
    """Control the complete processing pipeline."""

    engine = None

    start_time = None

    setup_logging(configured_log_file())

    logging.info(
        "%s_started_%s",
        script_name,
        execution_timestamp(),
    )

    try:
        with logged_step(1, "Load configuration"):
            config = load_config()

        with logged_step(2, "Create operational directories"):
            setup_directories(config)

        with logged_step(3, "Connect to PostgreSQL"):
            engine = create_database_engine(
                config
            )

        with logged_step(4, "Initialize the summary table"):
            initialize_database(
                engine,
                config["paths"].get(
                    "sql_init_file",
                    "sql/create_claims_summary_table.sql",
                ),
            )

        with logged_step(5, "Process and validate claims"):
            tracemalloc.start()

            start_time = time.perf_counter()

            process_claims(
                config,
                engine,
            )

        return 0

    except Exception:
        return 1

    finally:
        try:
            if start_time is not None:

                elapsed_time = (
                    time.perf_counter()
                    - start_time
                )

                logging.info(
                    "Execution Time: %.2f seconds",
                    elapsed_time,
                )

            if tracemalloc.is_tracing():

                current_memory, peak_memory = (
                    tracemalloc.get_traced_memory()
                )

                peak_memory_mb = (
                    peak_memory / (1024 * 1024)
                )

                tracemalloc.stop()

                logging.info(
                    "Peak Memory Usage: %.2f MB",
                    peak_memory_mb,
                )

            if engine is not None:
                engine.dispose()

                logging.info(
                    "Database resources released."
                )

        except Exception:
            logging.exception(
                "Resource cleanup failed with exception details."
            )

        finally:
            logging.info(
                "%s_ended_%s",
                script_name,
                execution_timestamp(),
            )


if __name__ == "__main__":
    sys.exit(main())
