# Exercise 02: Publish-Subscribe Channel

## 🎯 Enterprise Integration Pattern: Publish-Subscribe Channel

**Problem**: How can the sender broadcast an event to all interested receivers?

**Solution**: Use a Publish-Subscribe Channel where the sender publishes an event and all interested receivers subscribe to get their own copy.

**Difficulty**: ⭐⭐☆☆☆ (Beginner)  
**Time**: 45-60 minutes  
**Prerequisites**: Exercise 01 completed, Kafka cluster running

## 📚 Pattern Overview

Unlike point-to-point messaging, publish-subscribe allows **multiple independent consumers** to each receive a copy of every message. Each consumer has its own **consumer group**, ensuring they all get the same messages.

**Key Concept**: In Kafka, different consumer groups reading from the same topic implement the publish-subscribe pattern.

```
                    ┌──> [Consumer A] (group-a)
                    │
[Producer] ─> Topic ┼──> [Consumer B] (group-b)
                    │
                    └──> [Consumer C] (group-c)
```

## Learning Objectives

- Understand consumer groups in Kafka
- Deploy multiple independent consumers
- See how each consumer gets all messages
- Learn when to use pub-sub vs point-to-point

## Architecture

```
                         ┌─────────────────────┐
                         │  Email Service      │
                         │  (group: email)     │
                         └─────────────────────┘
                                   ▲
                                   │
┌──────────────┐         ┌────────┴────────┐
│   Producer   │────────>│  order-events   │
│  (New Order) │         │     (Topic)     │
└──────────────┘         └────────┬────────┘
                                   │
                                   ▼
                         ┌─────────────────────┐
                         │  Analytics Service  │
                         │  (group: analytics) │
                         └─────────────────────┘
                                   ▲
                                   │
                         ┌─────────────────────┐
                         │  Inventory Service  │
                         │  (group: inventory) │
                         └─────────────────────┘
```

## Implementation Tasks

### 1. Deploy Producer (Order Events)

Publishes order events to a single topic.

### 2. Deploy Three Independent Consumers

- **Email Consumer**: Sends order confirmation emails
- **Analytics Consumer**: Records metrics for dashboards
- **Inventory Consumer**: Updates stock levels

Each has a different consumer group, so each receives ALL messages.

### 3. Observe

All three consumers receive every message independently.

## Real-World Use Cases

- Order placed → email, SMS, analytics, inventory all notified
- User registration → welcome email, CRM update, analytics
- Payment received → invoice generation, accounting, fraud detection
- Sensor reading → logging, alerting, machine learning pipeline

## Files

- `k8s/01-topic.yaml` - Kafka topic
- `producer/app.py` - Order producer
- `consumers/email-service/app.py` - Email consumer
- `consumers/analytics-service/app.py` - Analytics consumer
- `consumers/inventory-service/app.py` - Inventory consumer
- `k8s/02-producer.yaml` - Producer deployment
- `k8s/03-consumers.yaml` - All consumer deployments
- `test.sh` - Testing script

## 🚀 Getting Started

### Step 1: Create the Project Structure

```bash
cd kafka/exercises/02-publish-subscribe

# Create directory structure
mkdir -p producer
mkdir -p consumers/{email-service,analytics-service,inventory-service}
mkdir -p k8s
```

### Step 2: Deploy the Kafka Topic

Create the topic that all services will use:

```bash
kubectl apply -f k8s/01-topic.yaml
```

### Step 3: Deploy the Producer

```bash
kubectl apply -f k8s/02-producer.yaml
```

### Step 4: Deploy All Consumers

```bash
kubectl apply -f k8s/03-consumers.yaml
```

### Step 5: Verify Deployment

```bash
# Check all pods are running
kubectl get pods -n kafka | grep -E 'order-producer|email-consumer|analytics-consumer|inventory-consumer'

# View logs from all consumers in parallel
kubectl logs -f deployment/email-consumer -n kafka &
kubectl logs -f deployment/analytics-consumer -n kafka &
kubectl logs -f deployment/inventory-consumer -n kafka &
```

---

## 📝 Implementation Details

### Producer: Order Event Generator

The producer simulates an e-commerce system creating new orders. Each order is published to the `order-events` topic.

**Message Format**:
```json
{
  "orderId": "ORD-12345",
  "customerId": "CUST-789",
  "amount": 149.99,
  "items": [
    {"productId": "PROD-001", "quantity": 2, "price": 49.99},
    {"productId": "PROD-002", "quantity": 1, "price": 50.01}
  ],
  "timestamp": "2026-03-01T10:30:00Z"
}
```

### Consumer 1: Email Service

- **Consumer Group**: `email-service-group`
- **Purpose**: Sends order confirmation emails to customers
- **Processing**: Extracts customer email, formats message, logs confirmation
- **Idempotent**: Tracks sent emails to avoid duplicates

### Consumer 2: Analytics Service

- **Consumer Group**: `analytics-service-group`
- **Purpose**: Records metrics for business intelligence dashboards
- **Processing**: Extracts order value, counts orders, calculates totals
- **Output**: Metrics stored for reporting

### Consumer 3: Inventory Service

- **Consumer Group**: `inventory-service-group`
- **Purpose**: Updates stock levels based on order items
- **Processing**: Decrements inventory for each product in order
- **Critical**: Must process every order to maintain accurate stock

---

## 🧪 Testing

### Automated Testing

Run the comprehensive test script:

```bash
# PowerShell
.\test.ps1

# Bash/Linux
bash test.sh
```

### Manual Testing

```bash
# 1. Monitor all consumers
kubectl logs -f deployment/email-consumer -n kafka | grep "Processing order" &
kubectl logs -f deployment/analytics-consumer -n kafka | grep "Recording metric" &
kubectl logs -f deployment/inventory-consumer -n kafka | grep "Updating inventory" &

# 2. Watch producer generate orders
kubectl logs -f deployment/order-producer -n kafka

# Expected: All three consumers show the SAME order IDs
```

### Validation Checklist

- [ ] All three consumers receive every message
- [ ] Each consumer processes messages independently
- [ ] Message order is preserved for each consumer
- [ ] Each consumer maintains its own offset

---

## 🔬 Experiments

### Experiment 1: Independent Consumption

Demonstrate that consumers are truly independent:

```bash
# Stop email consumer
kubectl scale deployment email-consumer --replicas=0 -n kafka

# Producer continues sending (or send 10 test messages)
# Check that analytics and inventory still receive all messages

# Restart email consumer
kubectl scale deployment email-consumer --replicas=1 -n kafka

# Email consumer catches up and processes missed messages
kubectl logs deployment/email-consumer -n kafka --tail=20
```

**Expected Result**: Email consumer processes all missed messages from where it left off.

### Experiment 2: Consumer Lag

```bash
# Create lag by stopping a consumer temporarily
kubectl scale deployment analytics-consumer --replicas=0 -n kafka

# Let producer send 50 messages
kubectl exec -it deployment/order-producer -n kafka -- python -c "
from producer import send_orders
send_orders(50)
"

# Check consumer lag
kubectl exec -it kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group analytics-service-group

# Restart and watch catch-up
kubectl scale deployment analytics-consumer --replicas=1 -n kafka
```

### Experiment 3: Adding a New Subscriber

Add a fourth consumer (e.g., fraud detection) without modifying existing services:

```bash
# Deploy new consumer with different group ID
kubectl apply -f k8s/04-fraud-detection-consumer.yaml

# New consumer receives all future messages
# Existing consumers unaffected
```

---

## 📊 Monitoring

### Check Consumer Group Status

```bash
# List all consumer groups
kubectl exec -it kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list

# View specific group details
kubectl exec -it kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group email-service-group
```

### View Topic Details

```bash
kubectl exec -it kafka-0 -n kafka -- kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic order-events
```

---

## 🎓 Key Concepts Explained

### Consumer Groups

Each consumer declares a **consumer group ID**:
- Same group = competing consumers (load balancing)
- Different groups = independent consumers (pub-sub)

```python
# Email Service
consumer = KafkaConsumer(
    'order-events',
    group_id='email-service-group',  # Unique group
    ...
)

# Analytics Service  
consumer = KafkaConsumer(
    'order-events',
    group_id='analytics-service-group',  # Different group
    ...
)
```

### Offset Management

Each consumer group maintains its own offset per partition:

```
Topic: order-events (partition 0)
Messages: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]

email-service-group offset:      7 ─┐
analytics-service-group offset:  9 ─┼─ Independent!
inventory-service-group offset:  5 ─┘
```

### Partitions and Parallelism

With **3 partitions** and **1 consumer per group**:
- Email service: reads partitions 0, 1, 2
- Analytics service: reads partitions 0, 1, 2
- Inventory service: reads partitions 0, 1, 2

Each consumer gets all messages but can parallelize across partitions.

---

## 🌍 Real-World Use Cases

### E-Commerce Order Processing
```
New Order Event
    ├─→ Email Service (confirmation email)
    ├─→ SMS Service (order notification)
    ├─→ Inventory Service (update stock)
    ├─→ Analytics Service (sales metrics)
    ├─→ Fraud Detection (risk scoring)
    ├─→ Shipping Service (create shipment)
    └─→ Accounting Service (revenue tracking)
```

### User Registration
```
User Registered Event
    ├─→ Welcome Email Service
    ├─→ CRM Service (create contact)
    ├─→ Analytics Service (user metrics)
    ├─→ Recommendation Service (initialize profile)
    └─→ Notification Service (push notification)
```

### IoT Sensor Data
```
Temperature Reading Event
    ├─→ Logging Service (time-series DB)
    ├─→ Alerting Service (threshold monitoring)
    ├─→ ML Pipeline (anomaly detection)
    └─→ Dashboard Service (real-time display)
```

---

## ❓ Deep Dive Questions

### Q1: What's the difference between consumer groups and topics?

**Topics** are message categories/streams:
- A topic is a logical channel for messages
- Multiple producers can write to one topic
- Multiple consumer groups can read from one topic

**Consumer Groups** determine consumption semantics:
- **Different groups** = pub-sub (everyone gets all messages)
- **Same group** = point-to-point (load balancing)

### Q2: When would you use pub-sub vs point-to-point?

**Use Publish-Subscribe when**:
- Multiple systems need the same data
- Each system has different processing logic
- Systems can be added dynamically
- Example: Order event → email, analytics, inventory

**Use Point-to-Point when**:
- Only one consumer should process each message
- Load balancing needed
- Order processing within ONE system
- Example: Payment processing workers

### Q3: How many partitions should the topic have?

Consider:
- **Throughput**: More partitions = more parallelism
- **Consumers**: Max parallelism = number of partitions
- **Latency**: More partitions = slightly higher latency
- **Trade-off**: Start with 3-6, monitor and adjust

For this exercise: **3 partitions** allows testing partition assignment.

### Q4: What happens if a consumer is slow?

- **Other consumers unaffected**: Each group independent
- **Consumer lag increases**: Offset falls behind
- **Messages accumulate**: Based on retention policy
- **Solution options**:
  - Scale consumer horizontally (add instances)
  - Optimize processing logic
  - Increase retention time
  - Add more partitions for parallelism

### Q5: Can consumers process messages out of order?

**Within a partition**: Order is ALWAYS preserved  
**Across partitions**: No global order guarantee

Example with 2 partitions:
```
Partition 0: [msg1, msg3, msg5] → Processed in order
Partition 1: [msg2, msg4, msg6] → Processed in order
Consumer might see: msg2, msg1, msg4, msg3, msg6, msg5
```

If order across ALL messages is critical: Use 1 partition (limits scalability).

### Q6: How do you ensure exactly-once delivery to each consumer?

1. **Enable idempotent producer** (prevents duplicate sends)
2. **Consumers handle idempotency** (check if already processed)
3. **Use transactional consumption** (commit offset with processing)

```python
# Idempotent consumer example
processed_ids = set()

for message in consumer:
    order_id = message.value['orderId']
    
    if order_id in processed_ids:
        continue  # Skip duplicate
    
    process_order(order_id)
    processed_ids.add(order_id)
    consumer.commit()  # Atomic: process + commit
```

---

## 🐛 Troubleshooting

### Problem: Consumer not receiving messages

**Check 1**: Is consumer running?
```bash
kubectl get pods -n kafka | grep consumer
```

**Check 2**: Is consumer connected to Kafka?
```bash
kubectl logs deployment/email-consumer -n kafka | grep "Subscribed"
```

**Check 3**: Is consumer in the right group?
```bash
kubectl exec -it kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list | grep email
```

**Check 4**: Are messages being produced?
```bash
kubectl logs deployment/order-producer -n kafka
```

### Problem: Consumer receiving duplicate messages

**Cause**: Consumer crashed before committing offset  
**Solution**: Implement idempotent processing (check message ID)

### Problem: Consumer lag increasing

```bash
# Check lag
kubectl exec -it kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group analytics-service-group

# If LAG column growing:
# 1. Scale consumer horizontally
kubectl scale deployment analytics-consumer --replicas=3 -n kafka

# 2. Or optimize processing logic
```

### Problem: Missing messages after consumer restart

**Check retention**: Messages older than retention period are deleted
```bash
kubectl exec -it kafka-0 -n kafka -- kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic order-events \
  --entity-type topics
```

**Increase retention** (7 days):
```bash
kubectl exec -it kafka-0 -n kafka -- kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic order-events \
  --add-config retention.ms=604800000
```

---

## 🎯 Success Criteria

You've completed this exercise when:

- [ ] Producer successfully publishes order events
- [ ] All three consumers receive every message
- [ ] Each consumer logs its specific processing logic
- [ ] Consumer groups show correct offset positions
- [ ] Stopping one consumer doesn't affect others
- [ ] Restarted consumer catches up (processes missed messages)
- [ ] You can explain why this is pub-sub pattern
- [ ] You can add a fourth consumer without code changes

---

## 🔄 Cleanup

```bash
# Delete all resources
kubectl delete -f k8s/

# Or delete namespace (if using dedicated namespace)
kubectl delete namespace kafka
```

---

## 📚 Additional Resources

- [Kafka Consumer Groups](https://kafka.apache.org/documentation/#consumerconfigs)
- [Publish-Subscribe Pattern](https://www.enterpriseintegrationpatterns.com/patterns/messaging/PublishSubscribeChannel.html)
- [Kafka Partition Assignment](https://kafka.apache.org/documentation/#consumerapi)

---

## 🚀 Next Steps

**Exercise 03**: Point-to-Point Channel (Competing Consumers)

Learn how multiple consumers in the SAME group achieve load balancing and fault tolerance.

---

## 💡 Key Takeaways

1. **Different consumer groups** = publish-subscribe pattern
2. **Each group** maintains independent offsets
3. **Adding subscribers** doesn't require producer changes
4. **Consumers are fully decoupled** from each other
5. **Kafka topic** acts as a durable event log
6. **Partition assignment** enables parallel processing within each group

---

**Pattern Mastered**: ✅ Publish-Subscribe Channel

You now understand how to broadcast events to multiple independent systems using Kafka consumer groups!
