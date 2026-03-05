# Exercise 14: Event Sourcing Pattern

## Enterprise Integration Pattern: Event Sourcing

**Problem**: How do you track all changes to application state over time and rebuild state at any point?

**Solution**: Store every state change as an event in an immutable append-only log. Current state is derived by replaying events. Kafka is perfect for this!

## Pattern Overview

Instead of storing current state in a database, store the sequence of events that led to that state. This provides complete audit trail, time travel capabilities, and the ability to rebuild state from scratch.

```
┌──────────────┐       ┌───────────────────┐       ┌──────────────┐
│   Commands   │──────>│   Event Store     │──────>│ Projections  │
│              │       │   (Kafka Topic)   │       │ (Read Models)│
└──────────────┘       │                   │       └──────────────┘
                       │ 1. AccountCreated │              ▲
                       │ 2. MoneyDeposited │              │
                       │ 3. MoneyWithdrawn │              │
                       │ 4. MoneyDeposited │              │
                       └───────────────────┘              │
                                │                         │
                                └─────── Replay ──────────┘
```

## Learning Objectives

- Store all state changes as events
- Rebuild state by replaying events
- Create multiple read models (projections) from events
- Implement temporal queries (state at any point in time)
- Handle event schema evolution

## Architecture: Banking System

```
┌───────────────────────────────────────────────────────────────┐
│                         Commands                               │
│  (CreateAccount, Deposit, Withdraw, Transfer)                 │
└───────────┬───────────────────────────────────────────────────┘
            ▼
┌───────────────────────────────────────────────────────────────┐
│                    Command Handler                             │
│  - Validate business rules                                     │
│  - Generate events                                             │
└───────────┬───────────────────────────────────────────────────┘
            ▼
┌───────────────────────────────────────────────────────────────┐
│                Event Store (Kafka Topic)                       │
│  account-events (partitioned by accountId)                     │
│  - AccountCreated                                              │
│  - MoneyDeposited                                              │
│  - MoneyWithdrawn                                              │
│  - AccountClosed                                               │
└───────────┬───────────────┬───────────────┬───────────────────┘
            │               │               │
            ▼               ▼               ▼
    ┌──────────┐    ┌──────────┐    ┌──────────────┐
    │ Current  │    │ Audit    │    │ Analytics    │
    │ Balance  │    │ Log      │    │ Dashboard    │
    │ (Redis)  │    │ (Postgres)│   │ (Timeseries) │
    └──────────┘    └──────────┘    └──────────────┘
```

## Event Types

### AccountCreated
```json
{
  "eventType": "AccountCreated",
  "eventId": "evt-001",
  "accountId": "acc-123",
  "timestamp": "2026-02-28T10:00:00Z",
  "data": {
    "accountNumber": "123-456-789",
    "accountType": "checking",
    "currency": "USD",
    "customerId": "cust-001"
  }
}
```

### MoneyDeposited
```json
{
  "eventType": "MoneyDeposited",
  "eventId": "evt-002",
  "accountId": "acc-123",
  "timestamp": "2026-02-28T10:05:00Z",
  "data": {
    "amount": 1000.00,
    "source": "wire-transfer",
    "transactionId": "txn-001"
  }
}
```

### MoneyWithdrawn
```json
{
  "eventType": "MoneyWithdrawn",
  "eventId": "evt-003",
  "accountId": "acc-123",
  "timestamp": "2026-02-28T10:10:00Z",
  "data": {
    "amount": 250.00,
    "destination": "atm-withdrawal",
    "transactionId": "txn-002"
  }
}
```

## Components

### 1. Command Service (Producer)
- Receives commands via REST API
- Validates business rules
- Publishes events to Kafka
- Uses optimistic locking for concurrency

### 2. Balance Projection (Consumer)
- Maintains current account balances in Redis
- Updates on every event
- Provides fast balance queries

### 3. Audit Projection (Consumer)
- Stores full audit trail in PostgreSQL
- Enables compliance reporting
- Supports temporal queries

### 4. Query Service
- Read-only API for balance and history
- Queries projections, not event store

### 5. Replay Service
- Rebuilds projections from scratch
- Used for new projections or fixing bugs

## Benefits

1. **Complete Audit Trail**: Every change is recorded
2. **Time Travel**: Query state at any point in past
3. **Debugging**: Replay events to reproduce bugs
4. **Multiple Read Models**: Different views for different needs
5. **Event-Driven**: Natural pub-sub for integrations
6. **Temporal Queries**: "What was balance on Feb 1st?"

## Challenges

1. **Event Schema Evolution**: Events are immutable
2. **Eventual Consistency**: Projections lag behind events
3. **Storage**: Events accumulate forever
4. **Complexity**: More moving parts than CRUD
5. **Querying**: Can't directly query events efficiently

## Real-World Use Cases

- **Banking**: Transaction history, account state
- **E-commerce**: Order lifecycle, inventory changes
- **Healthcare**: Patient record changes (HIPAA compliance)
- **Gaming**: Player actions, game state
- **Supply Chain**: Product movements, status changes
- **IoT**: Sensor readings, device state

## Implementation Tasks

### 1. Deploy Infrastructure
- Kafka cluster
- Redis (balance projection)
- PostgreSQL (audit projection)

### 2. Command Service
- REST API to accept commands
- Event generation and publishing
- Business rule validation

### 3. Balance Projection
- Consumes events
- Updates Redis with current balances
- Fast O(1) balance lookups

### 4. Audit Projection
- Consumes events
- Stores in PostgreSQL with temporal indexing
- Supports historical queries

### 5. Query Service
- GET /accounts/{id}/balance (from Redis)
- GET /accounts/{id}/history (from PostgreSQL)
- GET /accounts/{id}/balance?asOf=2026-02-28 (temporal query)

### 6. Replay Tool
- Rebuilds projections from events
- Useful for new projections or bug fixes

## Testing Scenarios

### Scenario 1: Basic Flow
```bash
# Create account
curl -X POST http://localhost:8080/accounts \
  -d '{"customerId": "cust-001", "accountType": "checking"}'

# Deposit
curl -X POST http://localhost:8080/accounts/acc-123/deposit \
  -d '{"amount": 1000.00}'

# Withdraw
curl -X POST http://localhost:8080/accounts/acc-123/withdraw \
  -d '{"amount": 250.00}'

# Check balance
curl http://localhost:8080/accounts/acc-123/balance
# Response: {"balance": 750.00}

# View history
curl http://localhost:8080/accounts/acc-123/history
```

### Scenario 2: Time Travel
```bash
# What was balance yesterday?
curl http://localhost:8080/accounts/acc-123/balance?asOf=2026-02-27T00:00:00Z

# All transactions in January
curl http://localhost:8080/accounts/acc-123/history?from=2026-01-01&to=2026-01-31
```

### Scenario 3: Rebuild Projection
```bash
# Delete Redis balance data
redis-cli FLUSHDB

# Replay all events
curl -X POST http://localhost:8080/admin/projections/balance/rebuild

# Verify balance is correct again
curl http://localhost:8080/accounts/acc-123/balance
```

## Files

- `k8s/01-infrastructure.yaml` - Kafka, Redis, PostgreSQL
- `services/command/app.py` - Command handler
- `services/balance-projection/app.py` - Balance consumer
- `services/audit-projection/app.py` - Audit consumer
- `services/query/app.py` - Query API
- `services/replay/app.py` - Replay tool
- `k8s/02-services.yaml` - All service deployments
- `test.sh` - End-to-end tests

## Success Criteria

- [ ] Commands generate events
- [ ] Balance projection updates in real-time
- [ ] Audit log stores all events
- [ ] Temporal queries return correct results
- [ ] Replay rebuilds projections correctly
- [ ] No mutable state in event store

## Advanced Exercises

1. **Snapshots**: Store periodic state snapshots to speed up replay
2. **Event Versioning**: Handle schema evolution (v1, v2 events)
3. **Distributed Tracing**: Track commands across all components
4. **Saga Pattern**: Implement multi-account transfers
5. **Stream Processing**: Real-time fraud detection with Kafka Streams

## Event Sourcing Anti-Patterns

❌ **Don't**:
- Store mutable events
- Delete events (except for legal compliance)
- Query event store directly for reads
- Use events for inter-service communication only

✅ **Do**:
- Keep events immutable
- Version event schemas
- Use projections for queries
- Implement snapshots for performance
- Handle schema evolution

## Next Steps

Exercise 15: CQRS (Command Query Responsibility Segregation)

## Questions to Consider

1. How do you handle event schema changes?
2. When should you create snapshots?
3. How long should events be retained?
4. What happens if a projection falls behind?
5. How do you test event-sourced systems?
6. Can you delete events for GDPR compliance?
