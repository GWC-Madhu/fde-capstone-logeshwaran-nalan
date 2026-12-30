import asyncio
import csv
import unittest
from pathlib import Path

import httpx

from main import reconcile, extract
from source_clients import Config, SourceError, request_json

ROOT = Path(__file__).resolve().parents[1]


def fixture(name):
    with (ROOT / "sample_data" / name).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.contacts = fixture("hubspot_contacts.csv")
        self.purchases = fixture("snowflake_purchases.csv")

    def test_expected_results(self):
        kept, rejected = reconcile(self.contacts, self.purchases)
        self.assertEqual([r["customer_id"] for r in kept], ["CUST001", "CUST002"])
        self.assertEqual([r["customer_id"] for r in rejected], ["CUST003", "CUST004", "CUST005"])
        self.assertIn("Missing or invalid email", rejected[0]["reasons"])
        self.assertIn("No matching HubSpot contact", rejected[1]["reasons"])
        self.assertEqual(kept[0]["total_purchase"], "12500.00")

    def test_duplicate(self):
        kept, rejected = reconcile(self.contacts + [self.contacts[0]], self.purchases)
        self.assertEqual(len(kept), 1)
        self.assertIn("Duplicate HubSpot customer ID", rejected[0]["reasons"])

    def test_bad_purchase(self):
        self.purchases[0]["total_purchase"] = "NaN"
        kept, rejected = reconcile(self.contacts, self.purchases)
        self.assertEqual(len(kept), 1)

    def test_duplicate_snowflake(self):
        kept, rejected = reconcile(self.contacts, self.purchases + [self.purchases[0]])
        self.assertEqual(len(kept), 1)
        self.assertIn("Duplicate Snowflake customer ID", rejected[0]["reasons"])

    def test_missing_source_rows(self):
        with self.assertRaises(SourceError):
            reconcile(self.contacts, self.purchases[:-1])


class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def test_mock_sequential_and_concurrent(self):
        sequential = await extract(Config.demo(), "sequential", "demo")
        concurrent = await extract(Config.demo(), "concurrent", "demo")
        self.assertEqual(sequential[:2], concurrent[:2])
        self.assertEqual(len(concurrent[0]), 4)
        self.assertEqual(len(concurrent[1]), 5)
        # No timing threshold: scheduler timing is not a correctness guarantee.

    async def test_unauthorized_fails(self):
        async def handler(request):
            return httpx.Response(401, json={"message": "never log response"})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with self.assertRaisesRegex(SourceError, "HTTP 401"):
                await request_json(client, "HubSpot", "POST", "https://example.test")

    async def test_rate_limit_retries(self):
        calls = 0
        async def handler(request):
            nonlocal calls
            calls += 1
            return (httpx.Response(429, headers={"Retry-After": "0"})
                    if calls == 1 else httpx.Response(200, json={"ok": True}))
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            status, result = await request_json(client, "HubSpot", "POST", "https://example.test")
        self.assertEqual(calls, 2)
        self.assertEqual(result, {"ok": True})

    async def test_no_blind_sql_resubmission(self):
        calls = 0
        async def handler(request):
            nonlocal calls
            calls += 1
            raise httpx.ReadTimeout("simulated timeout")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with self.assertRaises(SourceError):
                await request_json(client, "Snowflake submit", "POST",
                                   "https://example.test", retry=False)
        self.assertEqual(calls, 1)


if __name__ == "__main__":
    unittest.main()
