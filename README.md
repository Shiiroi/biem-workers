# biem-workers

24/7 background Python scripts and scrapers running on `biem`.

## Workers

- `retry_para.py` — Auto-retries launching Oracle Always Free `VM.Standard.A1.Flex` (`para`) in `ap-tokyo-1` every 90s via `para-retry.service` (logs to `logs/retry_para.log`).
- `comelec_sync.py` — 2022 COMELEC presidential ER scraper, PSGC mapper, and Supabase sync (completed/archived, `comelec-sync.service`).

## Setup

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```
