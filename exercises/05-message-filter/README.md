# Exercise 05: Message Filter Pattern

## Pattern Overview

**Message Filter** is an Enterprise Integration Pattern where a consumer selectively processes messages based on specific criteria, discarding irrelevant messages.

### Key Concepts

1. **Client-Side Filtering**: Consumer receives all messages but only processes those matching criteria
2. **Selective Consumption**: Reduces processing overhead by ignoring irrelevant data
3. **Filter Criteria**: Business rules that determine which messages to process
4. **Trade-offs**: Bandwidth vs. complexity vs. latency

### Real-World Analogy

Think of email spam filters - your inbox receives all emails, but filters sort them based on rules (sender, keywords, attachments). You only see what passes the filter.

## ⚠️ Important: This is NOT a Kafka Feature

**Message Filtering as implemented here is an application-level pattern, not a Kafka capability.**

### What's Actually Happening

```python
# This is just Python code - Kafka delivers EVERY message
for message in consumer:
    if order['amount'] > 1000:  # Application logic
        process(order)
    else:
        continue  # Still consumed from Kafka, just skipped
```

**Key Points:**
- ✅ Kafka delivers ALL messages to the consumer
- ✅ Consumer pays bandwidth cost for all messages
- ✅ Filtering happens in application memory (Python/Java/etc.)
- ❌ Kafka broker does NOT filter messages
- ❌ No bandwidth savings at network level

### Kafka-Native Alternatives

| Approach | Where Filtering Happens | Bandwidth Cost | Flexibility |
|----------|------------------------|----------------|-------------|
| **Client-Side Filter (This Exercise)** | Consumer application | High (all messages) | Very flexible |
| **Separate Topics** | Producer routes | Low (only relevant messages) | Less flexible |
| **Kafka Streams** | Stream processor | Medium | Very flexible |
| **ksqlDB** | SQL engine | Medium | SQL-based |

### When to Use This Pattern

✅ **Use Client-Side Filtering When:**
- Filter criteria changes frequently
- Different consumers need different filters
- Can't modify producer
- Filter is based on complex business logic
- Message volume is manageable (<10K/sec)

❌ **Don't Use When:**
- 90%+ messages filtered out → use separate topics
- Network bandwidth is limited
- Consumer can't handle message volume
- Filter criteria is static → filter at producer

### The "Kafka Way" Alternative

Instead of filtering, **route to different topics**:
```
Producer filters and routes:
  premium orders → premium-orders topic
  basic orders   → basic-orders topic

Consumers subscribe to relevant topics only
```

This is **Content-Based Router** pattern (Exercise 06).

## Architecture

```
                                  ┌─────────────────────────┐
                                  │   Order Event Producer  │
                                  │  (All Order Types)      │
                                  └───────────┬─────────────┘
                                              │
                                              ▼
                                  ┌─────────────────────────┐
                                  │   Kafka Topic:          │
                                  │   "all-orders"          │
                                  │   (3 partitions)        │
                                  └─────────┬───────────────┘
                                            │
                    ┌───────────────────────┼───────────────────────┐
                    │                       │                       │
                    ▼                       ▼                       ▼
        ┌──────────────────────┐ ┌──────────────────────┐ ┌──────────────────────┐
        │  High-Value Filter   │ │  Premium Customer    │ │  Regional Filter     │
        │  (amount > $1000)    │ │  Filter              │ │  (region == "US")    │
        │                      │ │  (tier == "premium") │ │                      │
        └──────────────────────┘ └──────────────────────┘ └──────────────────────┘
                    │                       │                       │
                    ▼                       ▼                       ▼
        ┌──────────────────────┐ ┌──────────────────────┐ ┌──────────────────────┐
        │  Process high-value  │ │  VIP customer        │ │  Regional warehouse  │
        │  order workflow      │ │  treatment           │ │  fulfillment         │
        └──────────────────────┘ └──────────────────────┘ └──────────────────────┘
```

## What You'll Learn

1. ✅ Implement client-side message filtering
2. ✅ Define and apply filter criteria
3. ✅ Understand filtering trade-offs
4. ✅ When to filter vs. when to use separate topics
5. ✅ Monitor filtered vs. processed message ratios

## Implementation Details

### Producer
Generates diverse order events with varying properties:
- Order amounts: $10 - $5000
- Customer tiers: basic, premium, vip
- Regions: US, EU, APAC, LATAM
- Order types: online, in-store, mobile
- Product categories: electronics, clothing, food, books

### Consumers

#### 1. High-Value Order Filter
- **Criteria**: `order.amount > $1000`
- **Use Case**: High-value orders need fraud checks and special handling
- **Group ID**: `high-value-orders-group`

#### 2. Premium Customer Filter
- **Criteria**: `customer.tier == "premium" OR customer.tier == "vip"`
- **Use Case**: Premium customers get expedited shipping and dedicated support
- **Group ID**: `premium-customer-group`

#### 3. Regional Filter
- **Criteria**: `order.region == "US"`
- **Use Case**: US orders route to US fulfillment centers
- **Group ID**: `us-regional-group`

### Filter Logic

Each consumer implements this pattern:
```python
for message in consumer:
    order = json.loads(message.value)
    
    # Apply filter criteria
    if not meets_criteria(order):
        continue  # Skip this message
    
    # Process only messages that pass filter
    process_order(order)
```

## When to Use Message Filter

### ✅ Use When:
- Filter criteria is consumer-specific (different consumers, different filters)
- Filter logic changes frequently
- Multiple consumers need different subsets of same data
- Source system can't pre-filter
- You need all data for monitoring/auditing

### ❌ Don't Use When:
- 90%+ of messages are filtered out (use separate topics instead)
- Filter criteria is static and known at producer
- Network bandwidth is constrained
- Consumer can't handle message volume
- Multiple consumers use same filter (use routing instead)

## Alternative: Topic-Per-Filter

Instead of filtering at consumer, create separate topics:
- `high-value-orders` (producer filters)
- `premium-customer-orders` (producer filters)
- `us-regional-orders` (producer filters)

**Trade-off**: Less flexible but more efficient when filters are stable.

## Prerequisites

- Completed Exercise 01 (Message Channel)
- Kafka cluster running (see [../../SETUP.md](../../SETUP.md))
- kubectl configured
- Docker installed

## Quick Start

### 1. Build Images
```bash
# From this directory
docker build -t order-producer-filter:latest ./producer
docker build -t high-value-filter:latest ./consumers/high-value-service
docker build -t premium-filter:latest ./consumers/premium-service
docker build -t regional-filter:latest ./consumers/regional-service
```

### 2. Deploy to Kubernetes
```bash
kubectl apply -f k8s/
```

### 3. Monitor Logs

**Producer:**
```bash
kubectl logs -f deployment/order-producer-filter -n kafka
```

**High-Value Filter:**
```bash
kubectl logs -f deployment/high-value-filter -n kafka
```

**Premium Filter:**
```bash
kubectl logs -f deployment/premium-filter -n kafka
```

**Regional Filter:**
```bash
kubectl logs -f deployment/regional-filter -n kafka
```

### 4. Observe Filtering

Watch the logs to see:
- Producer sends ALL orders
- Each consumer only processes messages matching its criteria
- Filtered-out messages are logged but not processed

## Expected Behavior

### Producer Output
```
Producing order ORD-000001: $2,450.00, premium, EU
Producing order ORD-000002: $45.00, basic, US
Producing order ORD-000003: $1,850.00, vip, US
```

### High-Value Filter Output
```
✅ Processing high-value order ORD-000001 ($2,450.00)
⏭️  Skipped order ORD-000002 ($45.00) - below threshold
✅ Processing high-value order ORD-000003 ($1,850.00)
```

### Premium Filter Output
```
✅ Processing premium customer order ORD-000001 (tier: premium)
⏭️  Skipped order ORD-000002 (tier: basic)
✅ Processing premium customer order ORD-000003 (tier: vip)
```

### Regional Filter Output
```
⏭️  Skipped order ORD-000001 (region: EU)
✅ Processing US order ORD-000002
✅ Processing US order ORD-000003
```

## Key Observations

1. **Same Data, Different Views**: All consumers read from same topic but process different subsets
2. **No Data Loss**: Filtered messages are still stored in Kafka, just not processed
3. **Independent Filters**: Each consumer has its own filter logic
4. **Consumer Lag**: Filtered messages still count toward consumer lag

## Testing Scenarios

### Scenario 1: Filter Effectiveness
```bash
# Check how many messages each filter processes vs. skips
kubectl logs deployment/high-value-filter -n kafka | grep -c "Processing"
kubectl logs deployment/high-value-filter -n kafka | grep -c "Skipped"
```

### Scenario 2: Multiple Matches
Some orders match multiple filters:
- Premium customer with high-value order → processed by 2 filters
- US region + premium + high-value → processed by all 3 filters

### Scenario 3: Scale Consumers
```bash
# Scale high-value filter (processes fewer messages, can handle more)
kubectl scale deployment/high-value-filter --replicas=1 -n kafka

# Scale regional filter (processes many messages, may need more)
kubectl scale deployment/regional-filter --replicas=3 -n kafka
```

## Monitoring

### Filter Efficiency Metrics
```bash
# View filter statistics in logs
kubectl logs deployment/high-value-filter -n kafka | tail -50
```

Each consumer logs statistics:
- Total messages received
- Messages processed (passed filter)
- Messages skipped (failed filter)
- Filter pass rate (%)

### Consumer Lag
```bash
kubectl exec my-cluster-kafka-pool-0 -n kafka -- \
  kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group high-value-orders-group
```

**Key Metric**: Lag should be low even if most messages are filtered (still reading them).

## Performance Tuning

### 1. Adjust Filter Selectivity
If filter is too restrictive (99% filtered):
- Consider separate topics
- Or use Content-Based Router (Exercise 06)

### 2. Batch Processing
Enable batch processing for better throughput:
```python
# In consumer
consumer = KafkaConsumer(
    max_poll_records=500,  # Process in batches
    fetch_min_bytes=1024   # Wait for more data
)
```

### 3. Async Processing
For heavy processing after filter:
```python
async def process_filtered_order(order):
    # Expensive operation on filtered subset
    pass
```

## Cleanup

```bash
kubectl delete -f k8s/
```

## Common Issues

### Issue 1: High Consumer Lag
**Symptom**: Consumer can't keep up with message volume
**Solution**: 
- Scale consumers horizontally
- Optimize filter logic (make it faster)
- Consider pre-filtering at producer

### Issue 2: Missing Messages
**Symptom**: Expected messages not processed
**Solution**:
- Check filter criteria logic
- Verify message format matches expectations
- Check for typos in field names

### Issue 3: All Messages Filtered Out
**Symptom**: Consumer skips every message
**Solution**:
- Verify filter criteria is correct
- Check producer is sending expected data
- Add logging to see actual message values

## Integration Pattern Comparison

| Pattern | Where Filtering Happens | Kafka Involvement | Pros | Cons |
|---------|------------------------|-------------------|------|------|
| **Message Filter (This)** | Consumer application | None (just reads all) | Flexible, no producer changes | Wastes bandwidth, consumer CPU |
| **Content-Based Router** | Producer (routes to topics) | Topic routing | Efficient, Kafka-native | Less flexible, producer changes |
| **Selective Consumer** | Producer (separate topics) | Topic per type | Very efficient | Many topics, rigid |
| **Kafka Streams Filter** | Stream processor | Stream API | Flexible, Kafka ecosystem | Adds Streams complexity |

**Key Insight**: Message Filter is a **general integration pattern**, not Kafka-specific. In Kafka, routing to different topics (Content-Based Router) is often better.

## Next Steps

After completing this exercise:

1. **Exercise 06: Content-Based Router** - Learn to route messages to different topics based on content
2. **Exercise 07: Message Translator** - Transform messages while filtering
3. **Exercise 08: Claim Check** - Combine filtering with external storage

## Discussion Questions

1. What percentage of filtered messages makes a filter inefficient?
2. Why is Message Filter NOT a Kafka feature? What does Kafka actually provide?
3. Should filtering happen at producer, broker, or consumer? Why?
4. When would you use client-side filtering vs. routing to separate topics?
5. How would you implement a dynamic filter that changes at runtime?
6. What metrics would you monitor for a production filter?

## Additional Resources

- [Enterprise Integration Patterns: Message Filter](https://www.enterpriseintegrationpatterns.com/patterns/messaging/Filter.html)
- [Kafka Consumer API](https://kafka.apache.org/documentation/#consumerapi)
- [Consumer Performance Tuning](https://kafka.apache.org/documentation/#consumerconfigs)

## Learning Outcomes

After this exercise, you should be able to:
- ✅ Implement client-side message filtering
- ✅ Understand that Message Filter is application-level, NOT a Kafka feature
- ✅ Choose between filtering and routing patterns
- ✅ Explain trade-offs: bandwidth vs. flexibility
- ✅ Monitor filter effectiveness
- ✅ Optimize filter performance
- ✅ Decide when to use separate topics instead

## Time to Complete
**Estimated**: 2 hours
- Setup: 15 minutes
- Implementation: 45 minutes
- Testing: 30 minutes
- Experimentation: 30 minutes
