"""FDE Topic 1.2: asynchronous customer purchase integration."""
import argparse
import asyncio
import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import httpx

from demo_server import demo_transport
from source_clients import Config, LAB_IDS, SourceError, fetch_hubspot, fetch_snowflake

ROOT = Path(__file__).resolve().parent
logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
# Avoid logging full vendor responses or HTTP headers.
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("capstone")


def valid_amount(value):
    """Decimal avoids binary floating-point surprises with monetary values."""
    try:
        amount = Decimal(str(value))
        if not amount.is_finite() or amount <= 0 or amount != amount.quantize(Decimal("0.01")):
            return None
        return amount
    except (InvalidOperation, ValueError):
        return None


def reconcile(contacts, purchases):
    """Snowflake is the base table. Match each row by customer_id."""
    contacts_by_id = defaultdict(list)
    purchases_by_id = defaultdict(list)
    for contact in contacts:
        if contact["customer_id"] in LAB_IDS:
            contacts_by_id[contact["customer_id"]].append(contact)
    for purchase in purchases:
        if purchase["customer_id"] in LAB_IDS:
            purchases_by_id[purchase["customer_id"]].append(purchase)

    # Each lab customer is expected in Snowflake. Missing source rows indicate
    # incorrect lab setup, not a normal rejected customer.
    missing = set(LAB_IDS) - purchases_by_id.keys()
    if missing:
        raise SourceError("Snowflake: missing expected lab IDs: " + ", ".join(sorted(missing)))

    kept, rejected = [], []
    for code in LAB_IDS:
        reasons = []
        matches = contacts_by_id.get(code, [])
        rows = purchases_by_id[code]
        if len(matches) == 0:
            reasons.append("No matching HubSpot contact")
        elif len(matches) > 1:
            reasons.append("Duplicate HubSpot customer ID")
        else:
            email = str(matches[0].get("email") or "").strip()
            # A small format check, not verification that the mailbox exists.
            local, separator, domain = email.partition("@")
            if not local or not separator or "." not in domain or " " in email or "@" in domain:
                reasons.append("Missing or invalid email")

        if len(rows) != 1:
            reasons.append("Duplicate Snowflake customer ID")
        else:
            row = rows[0]
            orders = str(row["total_orders"])
            amount = valid_amount(row["total_purchase"])
            if not orders.isascii() or not orders.isdecimal() or int(orders) <= 0:
                reasons.append("Total orders must be a positive whole number")
            if amount is None:
                reasons.append("Total purchase must be positive with at most 2 decimal places")

        if reasons:
            rejected.append({"customer_id": code, "reasons": reasons})
        else:
            contact = matches[0]
            kept.append({**contact, "total_orders": int(orders),
                         "total_purchase": format(amount, ".2f")})
    return kept, rejected


async def extract(cfg, strategy, mode):
    """One event loop, one async HTTP client, two independent source jobs."""
    transport = demo_transport(ROOT) if mode == "demo" else None
    async with httpx.AsyncClient(timeout=20.0, transport=transport,
                                 follow_redirects=False) as client:
        started = time.perf_counter()
        poll_interval = 0.1 if mode == "demo" else 1.0
        if strategy == "sequential":
            # Wait for A to finish before starting B.
            contacts = await fetch_hubspot(client, cfg)
            purchases = await fetch_snowflake(client, cfg, poll_interval)
        else:
            # Both jobs are scheduled. They overlap while waiting on network I/O.
            tasks = [asyncio.create_task(fetch_hubspot(client, cfg)),
                     asyncio.create_task(fetch_snowflake(client, cfg, poll_interval))]
            try:
                contacts, purchases = await asyncio.gather(*tasks)
            finally:
                # If one source fails, cancel or await the other before closing the client.
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.perf_counter() - started
    return contacts, purchases, elapsed


def save_results(folder, kept, rejected, summary):
    """Blocking file work runs in a worker thread via asyncio.to_thread."""
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "customers.json").write_text(json.dumps(kept, indent=2), encoding="utf-8")
    (folder / "rejected.log").write_text(
        "\n".join(f"{r['customer_id']} | {'; '.join(r['reasons'])}" for r in rejected) + "\n",
        encoding="utf-8")
    (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")


async def run(args):
    cfg = Config.demo() if args.mode == "demo" else Config.from_env(ROOT)
    strategies = ["sequential", "concurrent"] if args.strategy == "compare" else [args.strategy]
    measurements = {}
    results = []
    for strategy in strategies:
        log.info("Starting %s %s extraction", args.mode, strategy)
        contacts, purchases, elapsed = await extract(cfg, strategy, args.mode)
        kept, rejected = reconcile(contacts, purchases)
        measurements[strategy] = round(elapsed, 3)
        results.append((kept, rejected))
        print(f"{strategy}: {len(contacts)} HubSpot, {len(purchases)} Snowflake; "
              f"{len(kept)} valid, {len(rejected)} rejected; {elapsed:.3f}s")
    if len(results) == 2 and results[0] != results[1]:
        raise SourceError("Sources changed between benchmark runs; compare again")
    kept, rejected = results[-1]
    passed = (set(r["customer_id"] for r in kept) == {"CUST001", "CUST002"}
              and set(r["customer_id"] for r in rejected) == {"CUST003", "CUST004", "CUST005"})
    summary = {"mode": args.mode, "source_counts": {"hubspot": len(contacts),
               "snowflake": len(purchases)}, "total_customers": len(kept) + len(rejected),
               "valid": len(kept), "rejected": len(rejected),
               "seconds": measurements, "sample_acceptance_passed": passed}
    if not args.check_only:
        folder = ROOT / "output" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
        # asyncio.to_thread uses the loop's default ThreadPoolExecutor.
        await asyncio.to_thread(save_results, folder, kept, rejected, summary)
        print("Output:", folder)
    else:
        print("Connection and reconciliation checked; no output files saved.")
    print("Sample acceptance:", "PASS" if passed else "FAIL (review your lab inputs)")
    return 0 if passed else 2


def main():
    parser = argparse.ArgumentParser(description="HubSpot + Snowflake async capstone")
    parser.add_argument("--mode", choices=("demo", "live"), default="demo")
    parser.add_argument("--strategy", choices=("sequential", "concurrent", "compare"),
                        default="concurrent")
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    try:
        return asyncio.run(run(args))
    except (SourceError, OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        # Keep diagnostics useful while avoiding unexpected response content.
        log.error("%s", error if isinstance(error, SourceError) else type(error).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
