import argparse
import logging
import sys
from datetime import datetime

from src.config import get_config
from src.extractor import HubspotExtractor
from src.state_manager import StateManager
from src.loaders import S3Loader, PostgresLoader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def run_incremental(config):
    """Run incremental extraction based on last run timestamp."""
    logger.info("Starting incremental extraction...")

    state_manager = StateManager(config.state_file)
    since = state_manager.get_since(days_back=config.days_back)
    logger.info(f"Fetching deals modified since: {since}")

    extractor = HubspotExtractor(config.hubspot_access_token)

    deals_generator = extractor.fetch_deals_incremental(since=since)

    if config.target == "s3":
        loader = S3Loader(
            bucket=config.s3_bucket,
            prefix=config.s3_prefix,
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
        )
        count = loader.write_deals(deals_generator)
    elif config.target == "postgres":
        loader = PostgresLoader(
            host=config.postgres_host,
            port=config.postgres_port,
            database=config.postgres_db,
            user=config.postgres_user,
            password=config.postgres_password,
            table=config.postgres_table,
        )
        loader.create_table_if_not_exists()
        count = loader.upsert_deals(deals_generator)
    else:
        raise ValueError(f"Unknown target: {config.target}")

    state_manager.set_last_run()
    logger.info(f"Incremental extraction complete. Processed {count} deals.")
    return count


def run_full_refresh(config):
    """Run full extraction (ignores last run state)."""
    logger.info("Starting full refresh extraction...")

    state_manager = StateManager(config.state_file)
    state_manager.clear_state()

    extractor = HubspotExtractor(config.hubspot_access_token)

    deals_generator = extractor.get_all_deals()

    if config.target == "s3":
        loader = S3Loader(
            bucket=config.s3_bucket,
            prefix=config.s3_prefix,
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
        )
        count = loader.write_deals(deals_generator)
    elif config.target == "postgres":
        loader = PostgresLoader(
            host=config.postgres_host,
            port=config.postgres_port,
            database=config.postgres_db,
            user=config.postgres_user,
            password=config.postgres_password,
            table=config.postgres_table,
        )
        loader.create_table_if_not_exists()
        count = loader.upsert_deals(deals_generator)
    else:
        raise ValueError(f"Unknown target: {config.target}")

    state_manager.set_last_run()
    logger.info(f"Full refresh complete. Processed {count} deals.")
    return count


def main():
    parser = argparse.ArgumentParser(description="HubSpot to dbt pipeline")
    parser.add_argument(
        "--mode",
        choices=["incremental", "full-refresh"],
        default="incremental",
        help="Extraction mode",
    )
    parser.add_argument(
        "--target",
        choices=["s3", "postgres"],
        help="Override target destination",
    )
    parser.add_argument(
        "--days-back",
        type=int,
        help="Override days_back for incremental",
    )

    args = parser.parse_args()

    config = get_config()

    if args.target:
        config.target = args.target
    if args.days_back:
        config.days_back = args.days_back

    if args.mode == "incremental":
        run_incremental(config)
    else:
        run_full_refresh(config)


if __name__ == "__main__":
    main()
