import psycopg2
import logging
from typing import Generator, List, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class PostgresLoader:
    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
        table: str = "hubspot_deals",
    ):
        self.connection_params = {
            "host": host,
            "port": port,
            "database": database,
            "user": user,
            "password": password,
        }
        self.table = table

    def _get_connection(self):
        return psycopg2.connect(**self.connection_params)

    def create_table_if_not_exists(self):
        """Create the deals table if it doesn't exist."""
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS hubspot_deals (
            id VARCHAR(255) PRIMARY KEY,
            properties JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        CREATE INDEX IF NOT EXISTS idx_hubspot_deals_hs_object_id 
            ON hubspot_deals((properties->>'hs_object_id'));
        CREATE INDEX IF NOT EXISTS idx_hubspot_deals_lastmodified 
            ON hubspot_deals((properties->>'hs_lastmodifieddate'));
        """

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(create_table_sql)
            conn.commit()

    def upsert_deals(self, deals: Generator[dict, None, None]) -> int:
        """Upsert deals into PostgreSQL table."""
        upsert_sql = """
        INSERT INTO hubspot_deals (id, properties, updated_at)
        VALUES (%(id)s, %(properties)s, CURRENT_TIMESTAMP)
        ON CONFLICT (id) DO UPDATE SET
            properties = EXCLUDED.properties,
            updated_at = CURRENT_TIMESTAMP;
        """

        count = 0
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                for deal in deals:
                    deal_id = deal.get("id") or deal.get("properties", {}).get("hs_object_id")
                    if not deal_id:
                        continue

                    cur.execute(upsert_sql, {"id": deal_id, "properties": psycopg2.extras.Json(deal)})
                    count += 1

                    if count % 1000 == 0:
                        conn.commit()
                        logger.info(f"Upserted {count} deals...")

            conn.commit()

        logger.info(f"Upserted {count} deals into {self.table}")
        return count

    def batch_insert(self, deals: Generator[dict, None, None], batch_size: int = 1000) -> int:
        """Insert deals in batches using executemany."""
        insert_sql = """
        INSERT INTO hubspot_deals (id, properties)
        VALUES (%(id)s, %(properties)s)
        ON CONFLICT (id) DO NOTHING;
        """

        batch: List[dict] = []
        count = 0

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                for deal in deals:
                    deal_id = deal.get("id") or deal.get("properties", {}).get("hs_object_id")
                    if not deal_id:
                        continue

                    batch.append({"id": deal_id, "properties": psycopg2.extras.Json(deal)})

                    if len(batch) >= batch_size:
                        cur.executemany(insert_sql, batch)
                        conn.commit()
                        count += len(batch)
                        logger.info(f"Inserted {count} deals...")
                        batch = []

                if batch:
                    cur.executemany(insert_sql, batch)
                    conn.commit()
                    count += len(batch)

        logger.info(f"Inserted {count} deals into {self.table}")
        return count
