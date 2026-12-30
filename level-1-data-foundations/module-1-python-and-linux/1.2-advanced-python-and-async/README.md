# Async Customer Purchase Integration

FDE Level 1 | Module 1 | Topic 1.2 — Advanced Python & Async

## Use case

Reconcile a small set of HubSpot contacts with purchase totals in Snowflake.
The pipeline fetches both read-only sources, validates customer IDs and
purchase data, then writes accepted customers and rejection reasons to JSON
and a log file.

The default demo uses an in-process HTTP mock and fictional sample data. It
makes no network requests and needs no credentials.

## Files

- `main.py` — sequential/concurrent orchestration, reconciliation and output
- `source_clients.py` — read-only HubSpot and Snowflake HTTP clients
- `demo_server.py` — in-process HTTP mock transport for the demo
- `sample_data/` — fictional CSV fixtures used by the demo and tests
- `setup_snowflake.sql` — optional setup for a dedicated trial account
- `tests/test_pipeline.py` — validation, retry and async client tests
- `.env.example` — safe template for local live-mode credentials

## Run the demo

Use Python 3.10 or newer. From this directory:

```bash
python -m pip install -r requirements.txt
python main.py --mode demo --strategy compare
```

Run the tests with:

```bash
python -m unittest discover -s tests
```

The demo compares sequential and concurrent extraction using the same local
mock APIs, reconciles the results, and writes a timestamped directory under
`output/`. Use `--check-only` to validate without saving output files.

## Live mode

Live mode requires a HubSpot private app token and a short-lived Snowflake
programmatic access token restricted to the dedicated `FDE_API_ROLE`.

1. Provision only a dedicated trial account using `setup_snowflake.sql`; review
   its cost controls and grants before running it.
2. Copy `.env.example` to `.env` and replace every placeholder locally.
3. Confirm the HubSpot internal customer-ID property is correct.
4. Run `python main.py --mode live --strategy concurrent --check-only`.
5. Omit `--check-only` only when you want to save results under `output/`.

Never commit `.env` or live credentials. The example file contains placeholders
only. Do not use administrator credentials or run the SQL against a production
account.

## Async concepts

- `asyncio.gather` overlaps independent network-bound source reads.
- Sequential mode awaits each source before starting the next for comparison.
- `httpx.AsyncClient` is shared across requests and closed by an async context
  manager.
- `asyncio.to_thread` keeps synchronous output file writes off the event loop.
- Retry handling is limited to transient response statuses; a timed-out
  Snowflake submission is not blindly resubmitted.

This is a learning project, not a production integration. It does not include
production-grade secrets management, monitoring or a full data-quality policy.
