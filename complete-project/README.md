# Complete Project: E-Commerce Order Processing System

## Overview

Build a complete microservices-based order processing system that combines multiple Enterprise Integration Patterns with Kafka and Kubernetes.

## System Architecture

```
┌──────────────────┐
│   API Gateway    │ (REST API for orders)
└────────┬─────────┘
         │
         ▼
┌────────────────────────────────────────────────────────────┐
│                    Order Service                            │
│  - Validate order                                           │
│  - Publish OrderCreated event                               │
└────────┬───────────────────────────────────────────────────┘
         │
         ▼
┌────────────────────────────────────────────────────────────┐
│              order-events Topic (Kafka)                     │
│  Pattern: Publish-Subscribe Channel                         │
└───┬─────────┬──────────┬──────────┬──────────┬─────────────┘
    │         │          │          │          │
    ▼         ▼          ▼          ▼          ▼
┌────────┐ ┌───────┐ ┌──────────┐ ┌──────┐ ┌──────────┐
│ Email  │ │Payment│ │Inventory │ │Fraud │ │Analytics │
│Service │ │Service│ │ Service  │ │Detect│ │ Service  │
└────────┘ └───┬───┘ └────┬─────┘ └───┬──┘ └──────────┘
               │          │            │
               ▼          ▼            ▼
         ┌─────────┐ ┌─────────┐ ┌─────────┐
         │payment- │ │inventory│ │ fraud-  │
         │ events  │ │ events  │ │ events  │
         └─────────┘ └─────────┘ └─────────┘
                │          │            │
                └──────┬───┴────────────┘
                       ▼
              ┌──────────────────┐
              │ Fulfillment Svc  │ (Aggregator Pattern)
              │ - Wait for all   │
              │ - Create shipment│
              └──────────────────┘
                       │
                       ▼
              ┌──────────────────┐
              │ shipment-events  │
              └──────────────────┘
```

## Patterns Implemented

| # | Pattern | Where Used |
|---|---------|------------|
| 1 | Message Channel | All Kafka topics |
| 2 | Publish-Subscribe | order-events → multiple consumers |
| 3 | Point-to-Point | payment-events → single consumer group |
| 4 | Dead Letter Channel | Failed messages → DLQ topics |
| 5 | Message Filter | Analytics filters by product category |
| 6 | Content-Based Router | Orders routed by priority |
| 7 | Message Translator | Convert between JSON/Avro |
| 8 | Claim Check | Store large images in Redis |
| 9 | Aggregator | Wait for payment + inventory + fraud |
| 10 | Idempotent Consumer | Prevent duplicate order processing |
| 11 | Event Sourcing | Store all order state changes |
| 12 | Saga Pattern | Distributed transaction handling |

## Technologies

- **Kafka**: Message broker
- **Kubernetes**: Orchestration
- **Redis**: Caching, claim check storage, idempotency keys
- **PostgreSQL**: Order database, event store
- **Prometheus + Grafana**: Monitoring
- **Python/FastAPI**: Services
- **Avro**: Schema registry for messages

## Event Flow

### 1. Order Created
```json
{
  "eventType": "OrderCreated",
  "orderId": "order-123",
  "customerId": "cust-001",
  "items": [
    {"sku": "LAPTOP-001", "quantity": 1, "price": 999.99}
  ],
  "totalAmount": 999.99,
  "timestamp": "2026-02-28T10:00:00Z"
}
```

### 2. Services React (Pub-Sub)
- **Email Service**: Send confirmation email
- **Payment Service**: Charge credit card → PaymentProcessed event
- **Inventory Service**: Reserve items → InventoryReserved event
- **Fraud Detection**: Check patterns → FraudCheckCompleted event
- **Analytics**: Record metrics

### 3. Aggregation (Saga continues)
Once all three events received (payment, inventory, fraud):
- **Fulfillment Service**: Create shipment → ShipmentCreated event

### 4. Shipment Notification
- **Email Service**: Send shipping notification
- **SMS Service**: Send tracking link

## Failure Scenarios Handled

### Payment Failed
```
OrderCreated → PaymentFailed
  → InventoryReleased (compensating transaction)
  → OrderCancelled
  → Email: "Payment declined"
```

### Inventory Unavailable
```
OrderCreated → InventoryUnavailable
  → PaymentRefunded (compensating transaction)
  → OrderCancelled
  → Email: "Out of stock"
```

### Fraud Detected
```
OrderCreated → FraudDetected
  → PaymentVoided
  → InventoryReleased
  → OrderSuspended
  → Email: "Order under review"
```

## Service Details

### 1. Order Service
**Technology**: Python FastAPI
**Responsibilities**:
- REST API for creating orders
- Validate order data
- Publish OrderCreated events
- Event sourcing (store all events)

**Endpoints**:
- `POST /orders` - Create order
- `GET /orders/{id}` - Get order status
- `GET /orders/{id}/events` - Get order event history

### 2. Payment Service
**Technology**: Python + Stripe mock
**Patterns**: Point-to-Point, Idempotent Consumer
**Responsibilities**:
- Process payment
- Handle retries with idempotency
- Publish PaymentProcessed or PaymentFailed

### 3. Inventory Service
**Technology**: Python + PostgreSQL
**Patterns**: Idempotent Consumer
**Responsibilities**:
- Reserve inventory
- Check stock availability
- Publish InventoryReserved or InventoryUnavailable
- Release on compensating transaction

### 4. Fraud Detection Service
**Technology**: Python + Redis (rules cache)
**Patterns**: Message Filter
**Responsibilities**:
- Check order against fraud rules
- Flag suspicious orders
- Publish FraudCheckCompleted

**Rules**:
- Order > $5000
- Multiple orders from same IP in 1 hour
- Shipping address != billing address

### 5. Fulfillment Service
**Technology**: Python + PostgreSQL
**Patterns**: Aggregator, Saga
**Responsibilities**:
- Wait for payment + inventory + fraud events
- Create shipment when all succeed
- Trigger compensating transactions on failure
- Maintain saga state

### 6. Email Service
**Technology**: Python + SMTP mock
**Patterns**: Publish-Subscribe, Dead Letter Channel
**Responsibilities**:
- Send order confirmation
- Send shipping notification
- Send cancellation email
- Retry with DLQ for failures

### 7. Analytics Service
**Technology**: Python + TimescaleDB
**Patterns**: Message Filter, Pub-Sub
**Responsibilities**:
- Track order metrics
- Revenue by product
- Orders by hour
- Filter electronics vs clothing

## Deployment Architecture

### Kubernetes Resources
```
Namespace: ecommerce

Stateful:
- Kafka cluster (3 brokers)
- PostgreSQL (orders, inventory, saga-state)
- Redis (cache, idempotency)
- TimescaleDB (analytics)

Stateless:
- Order Service (2 replicas)
- Payment Service (3 replicas)
- Inventory Service (2 replicas)
- Fraud Detection (2 replicas)
- Fulfillment Service (2 replicas)
- Email Service (2 replicas)
- Analytics Service (1 replica)

Monitoring:
- Prometheus
- Grafana
- Alertmanager
```

## Topics

| Topic | Partitions | Consumers | Pattern |
|-------|------------|-----------|---------|
| order-events | 6 | Multiple groups | Pub-Sub |
| payment-events | 3 | Fulfillment service | Point-to-Point |
| inventory-events | 3 | Fulfillment service | Point-to-Point |
| fraud-events | 3 | Fulfillment service | Point-to-Point |
| shipment-events | 3 | Email, SMS services | Pub-Sub |
| order-events-dlq | 3 | DLQ inspector | Dead Letter |
| payment-events-dlq | 3 | DLQ inspector | Dead Letter |

## Saga State Machine

```
OrderCreated
    ↓
[Wait for payment + inventory + fraud]
    ↓
┌───────────────────┬──────────────────┐
│ All Success       │ Any Failed       │
↓                   ↓                  
CreateShipment      CompensatingTxns
    ↓                   ↓
ShipmentCreated     - Refund payment
                    - Release inventory
                    - Cancel order
```

## Idempotency Implementation

Each consumer maintains idempotency keys in Redis:

```python
def process_message(message):
    idempotency_key = message['eventId']
    
    # Check if already processed
    if redis.exists(f"processed:{idempotency_key}"):
        print(f"Skipping duplicate: {idempotency_key}")
        return
    
    # Process
    result = do_business_logic(message)
    
    # Mark as processed (24 hour TTL)
    redis.setex(f"processed:{idempotency_key}", 86400, "1")
    
    return result
```

## Monitoring Dashboards

### Order Processing Dashboard
- Orders per minute
- Average order value
- Success rate
- P95 processing time

### Saga Dashboard
- Active sagas
- Saga duration
- Failure rate by step
- Compensating transaction count

### Service Health Dashboard
- Service availability
- Consumer lag per service
- Error rate per service
- Request latency

## Testing Scenarios

### 1. Happy Path
```bash
# Create order
curl -X POST http://api/orders -d '{
  "customerId": "cust-001",
  "items": [{"sku": "LAPTOP-001", "quantity": 1, "price": 999.99}]
}'

# Should see:
# - Order confirmation email
# - Payment processed
# - Inventory reserved
# - Fraud check passed
# - Shipment created
# - Shipping notification email
```

### 2. Payment Failure
```bash
# Use test credit card that fails
curl -X POST http://api/orders -d '{
  "customerId": "cust-001",
  "paymentMethod": "card_declined",
  ...
}'

# Should see:
# - Payment failed
# - Inventory released (compensating)
# - Order cancelled
# - Cancellation email
```

### 3. Out of Stock
```bash
# Order unavailable item
curl -X POST http://api/orders -d '{
  "items": [{"sku": "SOLD-OUT", "quantity": 1}]
}'

# Should see:
# - Inventory check failed
# - Payment refunded (compensating)
# - Order cancelled
# - Out of stock email
```

### 4. Fraud Detection
```bash
# Large order from new customer
curl -X POST http://api/orders -d '{
  "customerId": "new-customer",
  "items": [{"sku": "LAPTOP-001", "quantity": 10, "price": 9999.90}]
}'

# Should see:
# - Fraud check flagged
# - Payment voided (compensating)
# - Inventory released (compensating)
# - Order suspended
# - Review required email
```

### 5. Service Failure with Recovery
```bash
# Stop payment service
kubectl scale deployment payment-service --replicas=0

# Create order
curl -X POST http://api/orders ...

# Order waits in payment queue

# Restart payment service
kubectl scale deployment payment-service --replicas=3

# Order processes successfully
```

## Implementation Phases

### Phase 1: Core Flow (Week 1)
- Order Service with OrderCreated events
- Payment Service (mock)
- Email Service
- Basic pub-sub

### Phase 2: Business Logic (Week 2)
- Inventory Service with database
- Fraud Detection with rules
- Fulfillment Service
- Basic saga coordination

### Phase 3: Resilience (Week 3)
- Dead Letter Channels
- Idempotent consumers
- Retry logic
- Compensating transactions

### Phase 4: Production-Ready (Week 4)
- Monitoring & alerting
- E2E tests
- Load testing
- Documentation

## Success Criteria

- [ ] All services deployed and healthy
- [ ] Happy path works end-to-end
- [ ] Failure scenarios handled correctly
- [ ] Compensating transactions work
- [ ] No duplicate processing
- [ ] Consumer lag < 100 messages
- [ ] P95 order processing < 5 seconds
- [ ] All metrics visible in Grafana
- [ ] Alerts configured

## Files Structure

```
complete-project/
├── README.md (this file)
├── architecture/
│   ├── diagrams/
│   └── decisions.md (ADRs)
├── infrastructure/
│   ├── kafka-cluster.yaml
│   ├── postgres.yaml
│   ├── redis.yaml
│   └── monitoring.yaml
├── services/
│   ├── order-service/
│   ├── payment-service/
│   ├── inventory-service/
│   ├── fraud-detection/
│   ├── fulfillment-service/
│   ├── email-service/
│   └── analytics-service/
├── k8s/
│   ├── namespaces.yaml
│   ├── topics.yaml
│   └── deployments.yaml
├── tests/
│   ├── e2e/
│   ├── integration/
│   └── load/
├── monitoring/
│   ├── dashboards/
│   └── alerts/
└── scripts/
    ├── deploy.sh
    ├── test.sh
    └── cleanup.sh
```

## Next Steps

1. Complete exercises 1-12 to build skills
2. Start Phase 1 of this project
3. Add one service at a time
4. Test each integration
5. Add resilience patterns
6. Deploy monitoring
7. Load test
8. Document learnings

## Advanced Extensions

Once complete, extend with:

1. **GraphQL API**: Replace REST with GraphQL
2. **WebSocket Notifications**: Real-time order updates
3. **Multi-region**: Deploy across regions with Kafka MirrorMaker
4. **Schema Registry**: Add Confluent Schema Registry for Avro
5. **Kubernetes Operators**: Build custom operator for order management
6. **Service Mesh**: Add Istio for traffic management
7. **GitOps**: Deploy with ArgoCD or Flux

## Learning Outcomes

By completing this project, you'll understand:

✅ Microservices architecture  
✅ Event-driven design  
✅ Enterprise Integration Patterns  
✅ Kafka in production  
✅ Kubernetes workload management  
✅ Distributed transactions (Sagas)  
✅ Error handling & resilience  
✅ Monitoring & observability  
✅ Testing distributed systems  
✅ DevOps practices  

This is production-ready knowledge applicable to real-world systems!
