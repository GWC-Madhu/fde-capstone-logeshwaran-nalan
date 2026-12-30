"""Two independent read-only API clients. No credentials are hard-coded."""
import asyncio
import os
import re
import time
from dataclasses import dataclass
from urllib.parse import quote, urlsplit

import httpx
from dotenv import load_dotenv

LAB_IDS = tuple(f"CUST{i:03}" for i in range(1, 6))
HUBSPOT_URL = "https://api.hubapi.com/crm/objects/2026-09/contacts/search"
SQL = """SELECT CUSTOMER_ID, TOTAL_ORDERS, TOTAL_PURCHASE
FROM FDE_CAPSTONE.RAW.CUSTOMER_PURCHASES
WHERE CUSTOMER_ID IN ('CUST001','CUST002','CUST003','CUST004','CUST005')
ORDER BY CUSTOMER_ID"""
USER_AGENT = "fde-async-lab/1.0"


class SourceError(Exception):
    """A source request or response failed; no partial dataset is published."""


@dataclass(frozen=True)
class Config:
    hubspot_token: str
    customer_property: str
    snowflake_url: str
    snowflake_token: str
    warehouse: str
    role: str

    @classmethod
    def from_env(cls, root):
        # .env stays on the learner's laptop. Existing environment values win.
        load_dotenv(root / ".env")

        def required(name):
            value = os.getenv(name, "").strip()
            if not value or value.startswith("replace_with_"):
                raise SourceError(f"Configure {name} in your local .env")
            return value

        address = required("SNOWFLAKE_ACCOUNT_URL")
        url = urlsplit(address)
        if (url.scheme != "https" or not url.hostname
                or not url.hostname.endswith(".snowflakecomputing.com")
                or url.username or url.password or url.port
                or url.path not in ("", "/") or url.query or url.fragment
                or "your_org" in address.lower()):
            raise SourceError("Use the HTTPS Snowflake account URL, without a path")
        prop = os.getenv("HUBSPOT_CUSTOMER_ID_PROPERTY", "customer_id").strip()
        if not re.fullmatch(r"[a-zA-Z0-9_]+", prop):
            raise SourceError("Check the HubSpot customer ID property internal name")
        role = os.getenv("SNOWFLAKE_ROLE", "FDE_API_ROLE")
        if role.upper() != "FDE_API_ROLE":
            raise SourceError("Use the dedicated FDE_API_ROLE, not an admin role")
        return cls(required("HUBSPOT_TOKEN"), prop, address.rstrip("/"),
                   required("SNOWFLAKE_TOKEN"),
                   os.getenv("SNOWFLAKE_WAREHOUSE", "FDE_WH"), role)

    @classmethod
    def demo(cls):
        # These values are never sent over the Internet. MockTransport handles them.
        return cls("fake-hubspot", "customer_id",
                   "https://demo-lab.snowflakecomputing.com",
                   "fake-snowflake", "FDE_WH", "FDE_API_ROLE")


async def request_json(client, source, method, url, *, retry=True, **kwargs):
    """Await HTTP I/O, retry temporary failures on safe read operations."""
    attempts = 3 if retry else 1
    for attempt in range(attempts):
        try:
            response = await client.request(method, url, **kwargs)
        except httpx.RequestError:
            if attempt + 1 == attempts:
                raise SourceError(f"{source}: connection or timeout error") from None
            await asyncio.sleep(2 ** attempt)
            continue

        if response.status_code in (429, 500, 502, 503, 504) and attempt + 1 < attempts:
            wait = response.headers.get("Retry-After", "")
            # Respect numeric Retry-After; fail rather than waiting over 30 seconds.
            delay = int(wait) if wait.isdecimal() else 2 ** attempt
            if delay > 30:
                raise SourceError(f"{source}: rate limited; retry later")
            await asyncio.sleep(delay)
            continue

        if response.status_code not in (200, 202):
            # Never print the entire body or request headers; they can contain secrets.
            raise SourceError(f"{source}: HTTP {response.status_code}")
        try:
            payload = response.json()
        except ValueError:
            raise SourceError(f"{source}: invalid JSON response") from None
        if not isinstance(payload, dict):
            raise SourceError(f"{source}: unexpected response format")
        return response.status_code, payload


async def fetch_hubspot(client, cfg):
    """Search only for the five fictional customer IDs, never list all contacts."""
    headers = {"Authorization": f"Bearer {cfg.hubspot_token}",
               "User-Agent": USER_AGENT}
    body = {
        "filterGroups": [
            {"filters": [{"propertyName": cfg.customer_property,
                          "operator": "EQ", "value": customer_id}]}
            for customer_id in LAB_IDS
        ],
        "properties": [cfg.customer_property, "firstname", "lastname", "email", "city"],
        "limit": 100,
    }
    records = []
    seen_cursors = set()
    # Each search page is read-only, despite using POST.
    for _ in range(100):
        status, page = await request_json(client, "HubSpot", "POST", HUBSPOT_URL,
                                          headers=headers, json=body)
        if status != 200 or not isinstance(page.get("results"), list):
            raise SourceError("HubSpot: unexpected search response")
        for record in page["results"]:
            props = record.get("properties", {})
            if not isinstance(props, dict):
                raise SourceError("HubSpot: invalid properties")
            code = str(props.get(cfg.customer_property) or "").strip().upper()
            if code in LAB_IDS:
                records.append({
                    "customer_id": code,
                    "firstname": props.get("firstname"),
                    "lastname": props.get("lastname"),
                    "email": props.get("email"),
                    "city": props.get("city"),
                })
        cursor = page.get("paging", {}).get("next", {}).get("after")
        if cursor is None:
            return records
        cursor = str(cursor)
        if cursor in seen_cursors:
            raise SourceError("HubSpot: repeated pagination cursor")
        seen_cursors.add(cursor)
        body["after"] = cursor
    raise SourceError("HubSpot: page limit exceeded")


async def fetch_snowflake(client, cfg, poll_interval=1.0, poll_limit=90):
    """Submit read-only SQL, poll HTTP 202, and collect all result partitions."""
    headers = {"Authorization": f"Bearer {cfg.snowflake_token}",
               "X-Snowflake-Authorization-Token-Type": "PROGRAMMATIC_ACCESS_TOKEN",
               "User-Agent": USER_AGENT, "Accept": "application/json"}
    url = cfg.snowflake_url + "/api/v2/statements"
    body = {"statement": SQL, "warehouse": cfg.warehouse, "role": cfg.role,
            "database": "FDE_CAPSTONE", "schema": "RAW", "timeout": 60}
    # Do not blindly resubmit SQL after a timeout: it might already be executing.
    status, page = await request_json(client, "Snowflake submit", "POST", url,
                                      retry=False, headers=headers, json=body)
    handle = page.get("statementHandle")
    deadline = time.monotonic() + poll_limit
    while status == 202:
        if not handle or time.monotonic() >= deadline:
            raise SourceError("Snowflake: query not ready before polling deadline")
        await asyncio.sleep(poll_interval)
        status, page = await request_json(
            client, "Snowflake poll", "GET", url + "/" + quote(str(handle), safe=""),
            headers=headers)
    handle = page.get("statementHandle") or handle
    metadata = page.get("resultSetMetaData", {})
    rows = page.get("data")
    if not isinstance(rows, list) or not isinstance(metadata, dict):
        raise SourceError("Snowflake: missing result data or metadata")

    partitions = metadata.get("partitionInfo", [])
    if not isinstance(partitions, list):
        raise SourceError("Snowflake: invalid partition metadata")
    for number in range(1, len(partitions)):
        if not handle:
            raise SourceError("Snowflake: statement handle missing")
        status, part = await request_json(
            client, "Snowflake partition", "GET", url + "/" + quote(str(handle), safe=""),
            params={"partition": number}, headers=headers)
        if status != 200 or not isinstance(part.get("data"), list):
            raise SourceError("Snowflake: missing partition data")
        rows.extend(part["data"])

    if metadata.get("numRows") is not None and len(rows) != int(metadata["numRows"]):
        raise SourceError("Snowflake: returned row count does not match metadata")
    records = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            raise SourceError("Snowflake: expected three columns in each row")
        code, orders, purchase = row
        records.append({"customer_id": str(code or "").strip().upper(),
                        "total_orders": orders, "total_purchase": purchase})
    return records
