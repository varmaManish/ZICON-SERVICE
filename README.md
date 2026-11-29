# TradingView Alternative

A real-time financial charting and market streaming platform inspired by TradingView. It combines Django REST APIs, WebSockets, Redis, PostgreSQL, Celery, Angular, RxJS, and TradingView Lightweight Charts to deliver live candlestick data, persistent chart layouts, watchlists, drawings, indicators, and subscription-based feature limits.

> **Status:** Architecture and engineering blueprint phase. Implementation follows the roadmap below.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Key Features](#key-features)
- [Technology Stack](#technology-stack)
- [System Architecture](#system-architecture)
- [Database Schema](#database-schema)
- [Authentication](#authentication)
- [REST API](#rest-api)
- [WebSocket Protocol](#websocket-protocol)
- [Subscription Tiers](#subscription-tiers)
- [Market Data and Storage](#market-data-and-storage)
- [Angular Frontend](#angular-frontend)
- [Local Development](#local-development)
- [Docker Services](#docker-services)
- [Environment Variables](#environment-variables)
- [Testing](#testing)
- [Deployment](#deployment)
- [Roadmap](#roadmap)
- [Security Considerations](#security-considerations)
- [License](#license)

---

## Overview

This project uses Django as the central backend for:

- Normalizing exchange market data
- Backfilling historical candles
- Aggregating OHLCV timeframes
- Publishing real-time market updates
- Managing authentication and authorization
- Persisting workspaces and chart state
- Enforcing subscription tier limits
- Running scheduled maintenance jobs

A single upstream market data worker consumes Binance streams and distributes normalized ticks to multiple users through Redis and Django Channels. Angular clients receive live updates through one multiplexed WebSocket connection.

---

## Architecture

### Architecture Principles

- **Single Upstream, Multi Downstream:** One ingestion worker maintains exchange connections and fans updates out to users.
- **Exchange-Agnostic Adapters:** Exchange-specific implementations can be replaced without changing consumers or frontend rendering.
- **Bounded Storage:** Market candles are retained for five hours.
- **Real-Time Delivery:** Live ticks are published through Redis Pub/Sub.
- **Single Multiplexed Socket:** One browser connection dynamically subscribes to multiple market streams.
- **Tier Enforcement:** Restrictions are applied in both DRF and WebSocket layers.
- **Rolling Data:** Historical and live candles are merged for chart requests.

### Architecture Flow

```text
Binance REST/WebSocket
          |
          v
Ingestion Daemon
  - Historical backfill
  - Live stream consumption
  - Exchange normalization
          |
          +--------------------------+
          |                          |
          v                          v
       Redis                     PostgreSQL
  - Tick Pub/Sub              - Rolling candles
  - Live candle cache         - Users and roles
  - WebSocket tickets         - Workspaces
          |                          ^
          v                          |
Django ASGI / DRF / Channels --------+
  - JWT authentication
  - REST APIs
  - WebSocket fan-out
          |
          v
Angular Client
  - RxJS WebSocket service
  - Lightweight Charts
  - Indicators and drawings
```

---

## Key Features

- Real-time Binance kline streaming
- PostgreSQL-backed five-hour candle history
- Redis live candle cache
- Redis WebSocket Pub/Sub fan-out
- JWT REST authentication
- Single-use WebSocket authentication tickets
- Dynamic multi-symbol WebSocket subscriptions
- FREE and PRO subscription tiers
- Watchlists with ordered symbols
- Saved chart layouts and indicators
- Persistent trend lines and chart drawings
- Candlestick and volume chart rendering
- Client-side SMA, EMA, and RSI calculations
- Responsive Angular trading terminal
- Celery and Celery Beat maintenance jobs
- Dockerized development stack
- Exchange-adapter support for future NSE/BSE integrations

---

## Technology Stack

| Area | Technology |
|---|---|
| Backend Framework | Django |
| REST API | Django REST Framework |
| Authentication | SimpleJWT |
| Real-Time Server | Django Channels |
| ASGI Server | Daphne or Uvicorn |
| Frontend | Angular |
| Reactive Programming | RxJS |
| Charting | TradingView Lightweight Charts |
| Database | PostgreSQL |
| Cache/Pub/Sub | Redis |
| Background Jobs | Celery |
| Scheduler | Celery Beat |
| Market Feed | Binance REST and WebSocket APIs |
| Development | Docker and Docker Compose |

---

## System Architecture

### Backend Services

| Service | Responsibility |
|---|---|
| `web` | Django ASGI server, REST API, WebSocket consumer |
| `db` | PostgreSQL database |
| `redis` | Pub/Sub, ticket storage, live candle cache |
| `celery_worker` | Candle cleanup and background tasks |
| `celery_beat` | Periodic task scheduling |
| `ingestor` | Binance feed consumption and candle normalization |

### Data Flow

1. The ingestion daemon backfills recent candles on startup or symbol activation.
2. Binance sends live kline updates to the ingestion daemon.
3. Klines are normalized into the canonical internal tick format.
4. Live ticks are cached in Redis.
5. Live ticks are published to symbol-specific Redis channels.
6. Django Channels joins matching groups and pushes updates to Angular clients.
7. Closed candles are upserted into PostgreSQL.
8. Celery Beat removes candles older than five hours.

---

## Database Schema

### Accounts and RBAC

#### `User`

- UUID primary key
- Unique email
- `role`: `ADMIN` or `TRADER`
- `tier`: `FREE` or `PRO`
- Optional tier expiration date

### Market Registry

#### `Symbol`

- Auto-incrementing primary key
- Unique ticker, such as `BTCUSDT`
- Base and quote assets
- Exchange identifier
- Decimal tick size
- Active status

#### `Candle`

- Big integer primary key
- Symbol foreign key
- Timeframe
- UTC open time
- Open, high, low, close, and volume decimals
- Unique key: `(symbol, timeframe, open_time)`
- Symbol/timeframe/open-time index
- Standalone open-time index for purge operations

### Workspace State

#### `Watchlist`

- UUID primary key
- Owning user
- Watchlist name
- Ordered many-to-many symbol relationship

#### `ChartLayout`

- UUID primary key
- Owning user
- Layout name
- Active symbol
- Timeframe
- Indicator JSON configuration
- Last-updated timestamp

#### `ChartDrawing`

- UUID primary key
- Associated chart layout
- Symbol
- Tool type
- Coordinate JSON
- Style JSON

---

## Authentication

### REST Authentication

The REST API uses short-lived JWT access tokens and rotating refresh tokens.

- Access token lifetime: 15 minutes
- Refresh token lifetime: 7 days
- Refresh tokens should be stored securely
- Access tokens are attached to HTTP requests using the bearer authorization header

### WebSocket Authentication

Native browser WebSockets do not allow custom Authorization headers. The platform uses a short-lived Redis ticket handshake:

1. Angular requests a WebSocket ticket from `POST /api/v1/auth/ws-ticket/`.
2. Django generates a UUIDv4 ticket.
3. Django stores `ws_ticket:<ticket>` in Redis with a 30-second TTL.
4. Angular connects with `?ticket=<ticket>`.
5. Django Channels atomically retrieves and deletes the ticket.
6. The Channels consumer attaches the corresponding user to the socket scope.
7. Invalid or reused tickets close the connection with code `4001`.

---

## REST API

All REST endpoints use `/api/v1/` as the API prefix.

### Authentication

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/auth/register/` | Register a free TRADER account |
| `POST` | `/auth/login/` | Obtain access and refresh tokens |
| `POST` | `/auth/refresh/` | Rotate JWT tokens |
| `POST` | `/auth/ws-ticket/` | Create a WebSocket authentication ticket |

### Markets

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/symbols/` | List active symbols |
| `GET` | `/candles/?symbol=BTCUSDT&tf=1m` | Get up to five hours of merged candles |

### Workspace

| Method | Endpoint | Description |
|---|---|---|
| `CRUD` | `/watchlists/` | Manage watchlists and symbol ordering |
| `CRUD` | `/layouts/` | Save and load chart layouts |
| `CRUD` | `/layouts/<id>/drawings/` | Manage persistent drawings |

### Administration

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/admin/symbols/` | Register a symbol and trigger backfill |
| `GET` | `/admin/system-health/` | Inspect ingestion, Redis, and database status |
| `POST` | `/admin/purge-now/` | Force an immediate candle purge |

Admin endpoints require the `ADMIN` role.

---

## WebSocket Protocol

### Connection

```text
ws://<host>/ws/market/?ticket=<uuid>
wss://<host>/ws/market/?ticket=<uuid>
```

A single WebSocket connection can subscribe to multiple market streams.

### Subscribe

```json
{
  "action": "SUBSCRIBE",
  "streams": [
    "BTCUSDT@1m",
    "ETHUSDT@1m"
  ]
}
```

### Unsubscribe

```json
{
  "action": "UNSUBSCRIBE",
  "streams": [
    "ETHUSDT@1m"
  ]
}
```

### Candle Update

```json
{
  "type": "CANDLE_UPDATE",
  "data": {
    "symbol": "BTCUSDT",
    "exchange": "BINANCE",
    "timeframe": "1m",
    "open_time": 1732900000,
    "open": "94120.50",
    "high": "94180.00",
    "low": "94100.25",
    "close": "94165.10",
    "volume": "14.832",
    "is_closed": false
  }
}
```

### Error

```json
{
  "type": "ERROR",
  "code": "TIER_LIMIT_EXCEEDED",
  "message": "Free tier allows max 3 live streams."
}
```

Stream subscriptions are checked against the user's tier before the Channels consumer joins a group.

---

## Subscription Tiers

| Feature | FREE | PRO |
|---|---:|---:|
| Watchlists | 1 | 10 |
| Symbols per watchlist | 10 | 100 |
| Saved chart layouts | 1 | Unlimited |
| Indicators per chart | 2 | Unlimited |
| Drawings per symbol | 5 | Unlimited |
| Concurrent WebSocket streams | 3 | 25 |
| Allowed timeframes | `1m`, `5m`, `15m`, `1h` | All, including `1s` and `4h` |

Tier limits must be enforced in:

- DRF permission classes
- Viewset validation
- Django Channels subscription handling
- Angular UI controls as a usability aid only

---

## Market Data and Storage

### Canonical Tick Format

All exchange adapters produce the same internal schema:

```json
{
  "symbol": "BTCUSDT",
  "exchange": "BINANCE",
  "timeframe": "1m",
  "open_time": 1732900000,
  "open": "94120.50",
  "high": "94180.00",
  "low": "94100.25",
  "close": "94165.10",
  "volume": "14.832",
  "is_closed": false
}
```

Decimal values are serialized as strings to prevent float precision loss.

### Historical Backfill

When a symbol is activated or the server starts:

1. Fetch the last 300 one-minute candles from Binance.
2. Normalize exchange values.
3. Bulk insert or upsert the rows into PostgreSQL.
4. Load Redis live candle state when required.

### Live Candle Updates

Binance kline stream:

```text
<symbol>@kline_1m
```

On each update:

1. Normalize the Binance kline.
2. Cache the current candle in Redis.
3. Publish it to `market:ticks:<symbol>`.
4. Upsert closed candles into PostgreSQL.

Redis live bar key format:

```text
candle:live:<symbol>:<timeframe>
```

### Rolling Retention

A Celery Beat task runs every 15 minutes:

```sql
DELETE FROM market_candle
WHERE open_time < NOW() - INTERVAL '5 hours';
```

Cleanup requirements:

- Deletion should occur in batches of 5,000 rows
- The purge should avoid large table locks
- Redis stale keys should be removed
- `EXPLAIN ANALYZE` should confirm efficient index usage
- Hard deletion is preferred over table partitioning for the initial implementation

---

## Angular Frontend

### Core Services

#### `AuthInterceptor`

- Adds JWT bearer tokens to API requests
- Detects access-token expiration
- Refreshes expired tokens
- Retries failed authorized requests

#### `MarketSocketService`

- Requests an ephemeral WebSocket ticket
- Creates an RxJS `WebSocketSubject`
- Keeps an active subscription set
- Uses exponential backoff
- Re-subscribes after reconnect

### Core Components

#### `ChartWrapperComponent`

- Encapsulates TradingView Lightweight Charts
- Uses `ResizeObserver`
- Renders candles and volume
- Calculates SMA, EMA, and RSI
- Updates live candle state
- Synchronizes drawings with the API

#### `WorkspaceLayoutComponent`

- Full-height CSS Grid shell
- Top toolbar
- Symbol search
- Timeframe controls
- Indicator modal
- User tier badge
- Drawing tool rail
- Chart canvas
- Watchlist sidebar
- Live flashing prices

---

## Local Development

### Prerequisites

- Docker
- Docker Compose
- Python 3.12 or newer
- Node.js 20 or newer
- Angular CLI
- PostgreSQL
- Redis

### Create Environment Files

```bash
cp .env.example .env
```

### Start Backend Services

```bash
docker compose up --build
```

### Install Frontend Dependencies

```bash
cd frontend
npm install
```

### Start Angular

```bash
ng serve
```

Typical local endpoints:

```text
Frontend:       http://localhost:4200
Django API:     http://localhost:8000/api/v1/
Django Admin:   http://localhost:8000/admin/
WebSocket:      ws://localhost:8000/ws/market/
```

---

## Docker Services

```yaml
services:
  web:
    # Django ASGI server
  db:
    # PostgreSQL
  redis:
    # Redis cache and Pub/Sub
  celery_worker:
    # Background task execution
  celery_beat:
    # Periodic task scheduler
  ingestor:
    # Binance market ingestion daemon
```

Production deployments should run the ASGI server behind TLS and configure Redis and PostgreSQL persistence separately.

---

## Environment Variables

Example:

```env
DJANGO_SECRET_KEY=replace-me
DJANGO_DEBUG=true
DJANGO_ALLOWED_HOSTS=localhost,127.0.0.1

POSTGRES_DB=market
POSTGRES_USER=market
POSTGRES_PASSWORD=replace-me
POSTGRES_HOST=db
POSTGRES_PORT=5432

REDIS_URL=redis://redis:6379/0
CELERY_BROKER_URL=redis://redis:6379/1
CELERY_RESULT_BACKEND=redis://redis:6379/2

BINANCE_REST_URL=https://api.binance.com
BINANCE_WS_URL=wss://stream.binance.com:9443/stream

JWT_ACCESS_LIFETIME_MINUTES=15
JWT_REFRESH_LIFETIME_DAYS=7
WS_TICKET_TTL_SECONDS=30
CANDLE_RETENTION_HOURS=5
```

Never commit real secrets or production credentials.

---

## Testing

Recommended test layers:

- Django model and migration tests
- DRF authentication and permission tests
- Tier-limit tests
- WebSocket subscription tests
- Redis ticket expiration tests
- Binance adapter normalization tests
- Candle aggregation tests
- Closed-candle upsert tests
- Purge task tests
- Angular service and component tests
- WebSocket reconnect tests
- End-to-end trading terminal tests

Load testing should cover:

- Concurrent WebSocket connections
- Redis Pub/Sub fan-out
- Group subscription churn
- Closed-candle database upserts
- Purge workload
- Repeated reconnect and resubscription behavior

---

## Deployment

Recommended production components:

- Managed PostgreSQL
- Managed Redis
- Gunicorn or Daphne through ASGI
- Redis channel layer
- Celery worker
- Celery Beat
- Dedicated ingestion service
- TLS termination
- Reverse proxy
- Static and media storage
- Centralized logs and metrics
- Health checks and alerts

Use separate Redis databases or instances for Pub/Sub, application caching, Celery, and ticket storage if operational isolation is required.

---

## Roadmap

### Phase 1A: Backend and Authentication

- Initialize Django, PostgreSQL, Redis, DRF, SimpleJWT, and Channels
- Implement custom users and RBAC
- Implement WebSocket ticket authentication
- Dockerize backend services

### Phase 1B: Ingestion and Rolling Storage

- Implement `BaseMarketAdapter`
- Implement `BinanceAdapter`
- Add historical backfill
- Add live kline ingestion
- Add Redis Pub/Sub updates
- Implement five-hour purge
- Verify purge query performance

### Phase 1C: Real-Time Fan-Out and Workspace APIs

- Implement multiplexed `MarketConsumer`
- Enforce live subscription limits
- Build watchlist CRUD
- Build layout CRUD
- Build drawing CRUD
- Add tier permissions

### Phase 1D: Angular Terminal

- Build dark-mode terminal shell
- Connect JWT and WebSocket services
- Integrate Lightweight Charts
- Add live candle updates
- Add watchlist streaming
- Add indicators and drawings
- Implement persistent workspace state

### Phase 2: Future Modules

Choose one or more after the core platform is stable:

- Event-driven price and indicator alerts
- Paper trading and matching engine
- NSE/BSE broker adapter
- Additional exchange support
- Advanced chart indicators
- Alert notifications
- Portfolio and position tracking

---

## Security Considerations

- Never expose JWT access or refresh tokens in logs
- Store refresh and sensitive tokens securely
- Keep WebSocket tickets short-lived and single-use
- Atomically consume WebSocket tickets
- Use HTTPS and secure WebSocket connections in production
- Validate every WebSocket subscription on the server
- Re-check tier limits on the backend
- Restrict admin endpoints by role
- Rate-limit authentication and REST endpoints
- Parameterize database operations
- Use environment variables for secrets
- Rotate credentials and Redis access keys
- Apply CORS restrictions
- Enable CSRF protection where appropriate
- Avoid logging canonical tick values containing sensitive data

---

## Project Structure

```text
backend/
  config/
  apps/
    accounts/
    market/
    workspace/
    ingestion/
    admin_api/
frontend/
  src/
    app/
      auth/
      market/
      chart/
      workspace/
docker/
  Dockerfile.backend
  Dockerfile.frontend
docker-compose.yml
.env.example
README.md
```

The exact structure can evolve as the implementation grows.

---

## License

Add your preferred license here, for example MIT, Apache-2.0, or GPL-3.0.
