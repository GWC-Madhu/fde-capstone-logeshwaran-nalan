"""In-process fake HTTP server: responses imitate API formats, no network calls."""
import asyncio
import csv

import httpx


def demo_transport(root):
    with (root / "sample_data/hubspot_contacts.csv").open(newline="", encoding="utf-8") as f:
        contacts = [{"id": str(i), "properties": row}
                    for i, row in enumerate(csv.DictReader(f), 1)]
    with (root / "sample_data/snowflake_purchases.csv").open(newline="", encoding="utf-8") as f:
        purchases = [[row["customer_id"], row["total_orders"], row["total_purchase"]]
                     for row in csv.DictReader(f)]

    async def respond(request):
        # Artificial network delay makes the concurrency difference measurable.
        await asyncio.sleep(0.35)
        if request.url.host == "api.hubapi.com" and request.method == "POST":
            import json
            body = json.loads(request.content)
            if "after" not in body:
                return httpx.Response(200, json={
                    "results": contacts[:2], "paging": {"next": {"after": "2"}}})
            return httpx.Response(200, json={"results": contacts[2:]})

        if request.method == "POST" and request.url.path == "/api/v2/statements":
            return httpx.Response(202, json={"statementHandle": "demo-query"})
        if request.url.path == "/api/v2/statements/demo-query":
            if request.url.params.get("partition") == "1":
                return httpx.Response(200, json={"data": purchases[3:]})
            return httpx.Response(200, json={
                "statementHandle": "demo-query",
                "resultSetMetaData": {
                    "numRows": len(purchases),
                    "partitionInfo": [{"rowCount": 3}, {"rowCount": 2}]},
                "data": purchases[:3]})
        return httpx.Response(404, json={"message": "unexpected mock request"})

    return httpx.MockTransport(respond)
