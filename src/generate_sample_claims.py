######################################################################
#                                                                    #
#  Project Name  : Batch 16 Python Task 8                            #
#  File Name     : generate_sample_claims.py                         #
#  Author        : Dibya Dyuti Bhalla                                #
#  Created Date  : 24-12-2026                                        #
#  Modified By   : Dibya Dyuti Bhalla                                #
#  Modified Date : 24-12-2026                                        #
#  Version       : 1.0                                               #
#  Language      : Python 3.10+                                      #
#                                                                    #
#  Description   : Generates 250,000 synthetic prescription claims   #
#                  with intentional commercial data anomalies.       #
#                                                                    #
######################################################################

# Pseudocode:
# 1. Initialize configuration and logging.
# 2. Set a fixed random seed for reproducibility.
# 3. Define drug codes, price bands and territories.
# 4. Create the destination CSV file.
# 5. Generate sequential claim identifiers.
# 6. Generate random drug codes and commercial values.
# 7. Introduce intentional data anomalies.
# 8. Write each generated record directly to the CSV.
# 9. Log the total number of generated records.

import configparser
import csv
import logging
import random
import sys

from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path


base_dir = Path(__file__).resolve().parent.parent

script_name = Path(__file__).name

TOTAL_CLAIMS = 250000

DRUG_PRICE_BANDS = {
    "DRG-ONC-01": (450.00, 1200.00),
    "DRG-IMM-02": (250.00, 850.00),
    "DRG-CRD-03": (45.00, 120.00),
    "DRG-NEU-04": (150.00, 600.00),
    "DRG-ONC-05": (450.00, 1200.00),
}

TERRITORIES = [
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST",
]

CSV_COLUMNS = [
    "claim_id",
    "drug_code",
    "territory",
    "vials_qty",
    "unit_price_usd",
    "rebate_pct",
    "claim_date",
]


def load_config():
    """Read application configuration."""

    config = configparser.ConfigParser(
        interpolation=None
    )

    config_path = (
        base_dir / "config" / "settings.ini"
    )

    if not config.read(
        config_path,
        encoding="utf-8"
    ):
        raise FileNotFoundError(
            f"Configuration not found: {config_path}"
        )

    return config


def setup_logging(log_file):
    """Configure terminal and persistent disk logging."""

    log_path = base_dir / log_file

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


def generate_territory():
    """Generate valid and intentionally invalid territories."""

    if random.random() < 0.01:
        return "UNKNOWN_ZONE"

    territory = random.choice(TERRITORIES)

    return random.choice([
        territory,
        territory.lower(),
        territory.title(),
        f" {territory.lower()} ",
    ])


def generate_quantity():
    """Generate positive quantities with occasional anomalies."""

    if random.random() < 0.01:
        return random.choice([0, -1, -2])

    return random.randint(1, 20)


def generate_rebate():
    """Generate valid, missing and invalid rebates."""

    probability = random.random()

    if probability < 0.05:
        return ""

    if probability < 0.06:
        return round(
            random.uniform(26.0, 40.0),
            2,
        )

    return round(
        random.uniform(0.0, 20.0),
        2,
    )


def generate_claim_date():
    """Generate a random date within 2026."""

    start_date = date(2026, 1, 1)

    random_days = random.randint(0, 364)

    claim_date = (
        start_date
        + timedelta(days=random_days)
    )

    return claim_date.isoformat()


def generate_claims(output_path):
    """Generate records directly into a CSV file."""

    random.seed(42)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    drug_codes = list(
        DRUG_PRICE_BANDS.keys()
    )

    with output_path.open(
        mode="w",
        newline="",
        encoding="utf-8",
    ) as csv_file:

        writer = csv.writer(csv_file)

        writer.writerow(CSV_COLUMNS)

        for index in range(
            1,
            TOTAL_CLAIMS + 1,
        ):
            claim_id = f"CLM-{index:06d}"

            drug_code = random.choice(
                drug_codes
            )

            minimum_price, maximum_price = (
                DRUG_PRICE_BANDS[drug_code]
            )

            unit_price = round(
                random.uniform(
                    minimum_price,
                    maximum_price,
                ),
                2,
            )

            territory = generate_territory()

            quantity = generate_quantity()

            rebate = generate_rebate()

            claim_date = generate_claim_date()

            writer.writerow([
                claim_id,
                drug_code,
                territory,
                quantity,
                f"{unit_price:.2f}",
                rebate,
                claim_date,
            ])

    logging.info(
        "Generated %s prescription claims.",
        TOTAL_CLAIMS,
    )

    logging.info(
        "Output file: %s",
        output_path,
    )


def main():
    """Control sample data generation."""

    setup_logging(configured_log_file())

    logging.info(
        "%s_started_%s",
        script_name,
        execution_timestamp(),
    )

    try:
        with logged_step(1, "Load configuration"):
            config = load_config()

        with logged_step(2, "Generate sample claims"):
            output_path = base_dir / config.get(
                "paths",
                "input_csv",
                fallback=(
                    "data/incoming/"
                    "wholesaler_claims_250k.csv"
                ),
            )

            generate_claims(output_path)

        return 0

    except Exception:
        return 1

    finally:
        logging.info(
            "%s_ended_%s",
            script_name,
            execution_timestamp(),
        )


if __name__ == "__main__":
    sys.exit(main())
