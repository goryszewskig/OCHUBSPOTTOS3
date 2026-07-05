import boto3
import json
import logging
from datetime import datetime
from typing import Generator
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class S3Loader:
    def __init__(
        self,
        bucket: str,
        prefix: str = "hubspot/deals",
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
    ):
        self.bucket = bucket
        self.prefix = prefix

        client_kwargs = {"service_name": "s3"}
        if aws_access_key_id and aws_secret_access_key:
            client_kwargs.update(
                {"aws_access_key_id": aws_access_key_id, "aws_secret_access_key": aws_secret_access_key}
            )

        self.s3 = boto3.client(**client_kwargs)

    def write_deals(self, deals: Generator[dict, None, None]) -> int:
        """Write deals to S3 as newline-delimited JSON."""
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        key = f"{self.prefix}/{timestamp}_deals.ndjson"
        count = 0

        with open("state/temp_deals.ndjson", "w") as f:
            for deal in deals:
                f.write(json.dumps(deal) + "\n")
                count += 1

        self.s3.upload_file(
            "state/temp_deals.ndjson",
            self.bucket,
            key,
            ExtraArgs={"ContentType": "application/x-ndjson"},
        )

        Path("state/temp_deals.ndjson").unlink(missing_ok=True)
        logger.info(f"Wrote {count} deals to s3://{self.bucket}/{key}")
        return count

    def write_parquet(self, deals: Generator[dict, None, None], filename: str = None) -> int:
        """Write deals to S3 as Parquet (requires pyarrow)."""
        import io
        import pandas as pd
        import pyarrow as pa

        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        key = filename or f"{self.prefix}/{timestamp}_deals.parquet"
        count = 0
        records = []

        for deal in deals:
            records.append(deal)
            count += 1

        if records:
            df = pd.DataFrame(records)
            buffer = io.BytesIO()
            df.to_parquet(buffer, engine="pyarrow", index=False)
            buffer.seek(0)

            self.s3.upload_fileobj(buffer, self.bucket, key)
            logger.info(f"Wrote {count} deals to s3://{self.bucket}/{key}")

        return count
