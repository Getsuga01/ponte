# Ponte: ERP-CRM Integration

Event-driven synchronization service between a simulated ERP and CRM with outbox pattern, idempotency, retry with backoff, and dead-letter queue.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  ERP Sim    │────▶│   RabbitMQ  │────▶│  CRM Sim    │
│  (8001)     │     │  (5672)     │     │  (8002)     │
└──────┬──────┘     └──────┬──────┘     └──────┬──────┘
       │                   │                   │
       │                   │                   │
       ▼                   ▼                   ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ PostgreSQL  │     │  Sync Svc   │     │ PostgreSQL  │
│  (5432)     │◀───▶│  (8003)     │◀───▶│  (5433)     │
└─────────────┘     └──────┬──────┘     └─────────────┘
                           │
                           ▼
                    ┌─────────────┐
                    │   Jaeger    │
                    │  (16686)    │
                    └─────────────┘
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| erp-sim | 8001 | ERP simulator with outbox pattern |
| crm-sim | 8002 | CRM simulator with idempotent consumers |
| sync | 8003 | Bidirectional sync service with dashboard |
| postgres-erp | 5432 | ERP database |
| postgres-crm | 5433 | CRM database |
| rabbitmq | 5672 | Message broker |
| jaeger | 16686 | Distributed tracing |

## Quick Start

```bash
# Start all services
docker compose up -d

# Check health
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health

# View dashboard
open http://localhost:8003/dashboard

# View traces
open http://localhost:16686
```

## API Endpoints

### ERP Simulator (8001)

- `POST /orders` - Create order (requires `Idempotency-Key` header)
- `POST /customers` - Create customer (requires `Idempotency-Key` header)
- `GET /health` - Health check

### CRM Simulator (8002)

- `GET /orders/{id}` - Get order
- `GET /customers/{id}` - Get customer
- `GET /health` - Health check

### Sync Service (8003)

- `GET /dashboard` - Web dashboard for failed events
- `POST /reprocess/{event_id}` - Reprocess failed event
- `GET /health` - Health check

## Idempotency

All mutating endpoints (`POST`, `PUT`) require an `Idempotency-Key` header. Duplicate requests with the same key return the same response without creating duplicate resources.

```bash
curl -X POST http://localhost:8001/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-123" \
  -d '{"external_id": "ORD-001", "data": {"total": 100.00}}'
```

## Retry & Dead Letter Queue

Failed event processing follows exponential backoff:
- Attempt 1: 1s delay
- Attempt 2: 2s delay
- Attempt 3: 4s delay
- Attempt 4: 8s delay
- Attempt 5: 16s delay
- After 5 failures: moves to DLQ

Events in DLQ are visible in the dashboard and can be manually reprocessed.

## Distributed Tracing

All services propagate OpenTelemetry trace context via RabbitMQ headers. Traces are visible in Jaeger at http://localhost:16686.

## Development

```bash
# Install dependencies
pip install -e ".[dev]"

# Run tests
pytest -q

# Lint
ruff check .

# Type check
mypy .
```

## Project Structure

```
ponte/
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── shared/
│   ├── __init__.py
│   ├── config.py
│   └── events.py
├── services/
│   ├── erp_sim/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── models.py
│   │   ├── routes.py
│   │   ├── outbox.py
│   │   └── outbox_relay.py
│   ├── crm_sim/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── models.py
│   │   ├── routes.py
│   │   └── consumers.py
│   └── sync/
│       ├── __init__.py
│       ├── main.py
│       ├── dashboard.py
│       └── reprocess.py
└── tests/
    ├── test_health.py
    ├── test_erp_sim.py
    ├── test_outbox.py
    ├── test_crm_sim.py
    ├── test_consumers.py
    ├── test_sync.py
    ├── test_dashboard.py
    ├── test_contract.py
    └── test_e2e.py
```