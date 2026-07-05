import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass
class Config:
    hubspot_access_token: str = os.getenv("HUBSPOT_ACCESS_TOKEN", "")
    aws_access_key_id: str = os.getenv("AWS_ACCESS_KEY_ID", "")
    aws_secret_access_key: str = os.getenv("AWS_SECRET_ACCESS_KEY", "")
    s3_bucket: str = os.getenv("S3_BUCKET", "")
    s3_prefix: str = os.getenv("S3_PREFIX", "hubspot/deals")
    postgres_host: str = os.getenv("POSTGRES_HOST", "")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "")
    postgres_user: str = os.getenv("POSTGRES_USER", "")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "")
    postgres_table: str = os.getenv("POSTGRES_TABLE", "hubspot_deals")
    state_file: str = os.getenv("STATE_FILE", "state/last_run.json")
    days_back: int = int(os.getenv("DAYS_BACK", "1"))
    target: str = os.getenv("TARGET", "s3")


def get_config() -> Config:
    return Config()
