# Zicon Service

The live-data part of **Zicon**, a crypto charting terminal. It contains two programs:

- **Ingestor** reads candles and prices from Binance, stores closed candles in Postgres and keeps the live bar in Redis.
- **Live gateway** is the WebSocket server the browser connects to for real-time updates. It does not touch the database.

Zicon is three repositories that run side by side:

| Repo | What it does |
|---|---|
| [ZICON-API](https://github.com/varmaManish/ZICON-API) | Django REST API, accounts, saved layouts, admin, and the Postgres and Redis setup |
| **ZICON-SERVICE** (this one) | Ingestor and live WebSocket gateway |
| [ZICON-WEB](https://github.com/varmaManish/ZICON-WEB) | Angular web app |

## What you need

- Python 3.11 or newer
- Postgres and Redis running. The easiest way is the Docker file in the API repo (`dev\compose.yml`). Complete the API repo's setup first so the database tables and the `poller_rw` database user exist.

## Ports

| Port | Used by |
|---|---|
| 8400 | live gateway |

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env
```

Edit `.env`:

| Setting | Purpose |
|---|---|
| `REDIS_URL` | Redis connection |
| `POLLER_DATABASE_URL` | Postgres connection for the restricted `poller_rw` user |
| `BINANCE_REST_URL`, `BINANCE_WS_URL` | Binance endpoints. If Binance is blocked in your country, use `https://data-api.binance.vision` and `wss://data-stream.binance.vision` |

## Run

Both programs read their settings from environment variables, so load `.env` first. In PowerShell:

```powershell
Get-Content .env | ForEach-Object { if ($_ -match '^\s*([^#=]+)=(.*)$') { Set-Item "env:$($Matches[1].Trim())" $Matches[2].Trim() } }

.\.venv\Scripts\python.exe -m poller.ingestor     # terminal 1
.\.venv\Scripts\python.exe -m poller.gateway      # terminal 2 (load .env there too)
```

When the ingestor is ready you will see `ws connected`. On start it downloads the last 24 hours of candles. It also fills in any older hours that are missing, so the history is complete after a restart.

## How it works

- Only one ingestor runs at a time. A leader lock in Redis decides which one, so a second copy waits as standby.
- Symbols come from the database. When an admin adds or disables a symbol in the API, the ingestor picks it up without a restart.
- The gateway can be run more than once, because all its state is in Redis.

## History window

`contracts/retention.json` sets how much history is kept (24 hours). The API repo has its own copy of this file. **Keep the two files identical.**

## Notes

- Never commit `.env`. It is in `.gitignore`.
- Market data comes from Binance and may be delayed. Nothing here is financial advice.
