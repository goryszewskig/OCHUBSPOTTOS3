import hubspot
from hubspot.crm.deals import BatchReadInputSimplePublicObjectId, SimplePublicObjectId
from datetime import datetime, timedelta
from typing import Generator, Optional
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class HubspotExtractor:
    DEFAULTS_PROPERTIES = [
        "dealname",
        "amount",
        "closedate",
        "dealstage",
        "pipeline",
        "hs_lastmodifieddate",
        "createdate",
        "hs_object_id",
    ]

    def __init__(self, access_token: str, properties: Optional[list] = None):
        self.client = hubspot.Client.new(access_token=access_token)
        self.properties = properties or self.DEFAULTS_PROPERTIES

    def fetch_deals_incremental(
        self, after: Optional[str] = None, since: Optional[str] = None
    ) -> Generator[dict, None, None]:
        """Fetch deals with optional incremental filter via lastmodifieddate."""
        while True:
            api_response = self.client.crm.deals.basic_api.get_page(
                limit=100,
                properties=self.properties,
                after=after,
                archived=False,
                properties_with_history=["hs_lastmodifieddate"] if since else None,
            )

            for deal in api_response.results:
                deal_dict = deal.model_dump()
                if since:
                    last_modified = deal_dict.get("properties", {}).get(
                        "hs_lastmodifieddate"
                    )
                    if last_modified and last_modified < since:
                        continue
                yield deal_dict

            if not api_response.paging or not api_response.paging.next:
                break

            after = api_response.paging.next.after

    def get_all_deals(
        self, properties_to_fetch: Optional[list] = None
    ) -> Generator[dict, None, None]:
        """Original get_all_deals for full refresh."""
        if properties_to_fetch is None:
            properties_to_fetch = self.properties

        after = None
        while True:
            api_response = self.client.crm.deals.basic_api.get_page(
                limit=100,
                properties=properties_to_fetch,
                after=after,
                archived=False,
            )

            for deal in api_response.results:
                yield deal.model_dump()

            if not api_response.paging or not api_response.paging.next:
                break

            after = api_response.paging.next.after

    def fetch_all_object_types(
        self, since: Optional[str] = None
    ) -> Generator[tuple[str, dict], None, None]:
        """Example: fetch deals, contacts, companies incrementally."""
        object_types = ["deals", "contacts", "companies"]

        for obj_type in object_types:
            logger.info(f"Fetching {obj_type} incrementally since {since}")
            try:
                yield from self._fetch_object_type(obj_type, since)
            except Exception as e:
                logger.error(f"Failed to fetch {obj_type}: {e}")

    def _fetch_object_type(
        self, object_type: str, since: Optional[str] = None
    ) -> Generator[tuple[str, dict], None, None]:
        """Fetch a specific object type with pagination."""
        after = None
        properties = self._get_properties_for_type(object_type)

        while True:
            api_response = self.client.crm.basic_api.get_page(
                object_type=object_type.upper(),
                limit=100,
                properties=properties,
                after=after,
                archived=False,
            )

            for obj in api_response.results:
                yield object_type, obj.model_dump()

            if not api_response.paging or not api_response.paging.next:
                break

            after = api_response.paging.next.after

    def _get_properties_for_type(self, object_type: str) -> list:
        """Return appropriate properties per object type."""
        props = {
            "deals": self.properties,
            "contacts": ["firstname", "lastname", "email", "hs_lastmodifieddate"],
            "companies": [
                "name",
                "domain",
                "industry",
                "hs_lastmodifieddate",
            ],
        }
        return props.get(object_type, self.properties)
