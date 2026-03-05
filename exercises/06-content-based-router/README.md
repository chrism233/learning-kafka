# Exercise 06: Content-Based Router Pattern

## ⚠️ Important: Is This a Kafka Feature?

**Short answer:** The routing logic is application code, BUT it leverages Kafka's native topic architecture.

**What's Application-Level:**
- ❌ The routing logic in the producer (deciding which topic based on content)
- ❌ Kafka doesn't inspect message content or automatically route messages
- ❌ You write the `determine_routing()` function yourself

**What's Kafka-Native:**
- ✅ Using multiple topics to segregate message types
- ✅ Consumers subscribing only to topics they need
- ✅ Kafka delivering only relevant messages (not filtering after delivery)
- ✅ This is the **idiomatic Kafka pattern** for handling different message types

**Comparison:**
```
Message Filter (Ex 05): Application fights against Kafka
  └─ One topic → All consumers read everything → Filter in app code

Content-Based Router (Ex 06): Application works with Kafka
  └─ Multiple topics → Each consumer reads relevant topic → No filtering needed
```

**Analogy:** Kafka provides separate lanes on a highway (topics). Your application code decides which lane each car (message) should use. Once in the correct lane, cars naturally reach the right destination without additional filtering.

## Pattern Overview

**Content-Based Router** is an Enterprise Integration Pattern where a producer examines message content and routes it to different channels (topics) based on that content. This is the **"Kafka way"** of handling different message types.

### Key Concepts

1. **Producer-Side Routing**: Producer decides which topic based on message content
2. **Topic Per Type**: Each message type gets its own topic
3. **Selective Subscription**: Consumers only subscribe to topics they care about
4. **Efficient Bandwidth**: Consumers only receive relevant messages
5. **Clear Separation**: Topics represent different business domains

### Real-World Analogy

Think of a postal sorting center - mail is sorted by destination (zip code, country) and placed in different bins. Each delivery truck only takes mail from the bins for its route. No truck carries irrelevant mail.

## 🎯 This IS the Kafka Way!

**Unlike Message Filter (Exercise 05), this pattern leverages Kafka's architecture correctly.**

**What makes it "Kafka-native":**
- Uses Kafka's topic system as intended (separation of concerns)
- Consumers receive only relevant messages (Kafka doesn't waste bandwidth)
- No post-delivery filtering needed (efficient)
- Scales naturally with Kafka's partitioning (each topic can scale independently)

**What's still application code:**
- The routing decision logic (you write `if tier == 'premium': send to premium-orders`)
- Kafka doesn't auto-route based on content - you explicitly call `send(topic, message)`

### Comparison with Message Filter

| Aspect | Message Filter (Ex 05) | Content-Based Router (This) |
|--------|----------------------|---------------------------|
| **Where routing happens** | Consumer filters | Producer routes |
| **Bandwidth usage** | High (all messages to all consumers) | Low (only relevant messages) |
| **Consumer CPU** | High (filter logic) | Low (just process) |
| **Flexibility** | High (change filter anytime) | Medium (add topics as needed) |
| **Kafka's role** | Just storage (misused) | Topic routing (proper use) |
| **Implementation** | 100% application code | App logic + Kafka topics |
| **Best for** | Volatile, consumer-specific filters | Stable business domains |

### When to Use Content-Based Router

✅ **Use This Pattern When:**
- Message types represent distinct business domains
- Filter criteria is stable and known
- Multiple consumers need same filtered subset
- Bandwidth efficiency matters
- You want clear topic organization
- Message volume is high

❌ **Use Message Filter Instead When:**
- Filter criteria changes frequently
- Each consumer has unique filter logic
- Can't modify producer
- Filter is based on consumer-specific business rules

## Architecture

```
                    ┌─────────────────────────────┐
                    │  Smart Order Producer       │
                    │  (Content-Based Router)     │
                    │                             │
                    │  Examines each order and    │
                    │  routes to appropriate topic│
                    └──────────┬──────────────────┘
                               │
                ┌──────────────┼──────────────┬──────────────┐
                │              │              │              │
                ▼              ▼              ▼              ▼
    ┌──────────────────┐ ┌─────────────┐ ┌─────────────┐ ┌────────────┐
    │ premium-orders   │ │ basic-orders│ │high-value-  │ │us-orders   │
    │ topic            │ │ topic       │ │orders topic │ │topic       │
    │ (premium/vip)    │ │ (basic)     │ │ (>$1000)    │ │ (US only)  │
    └────────┬─────────┘ └──────┬──────┘ └──────┬──────┘ └─────┬──────┘
             │                  │               │              │
             ▼                  ▼               ▼              ▼
    ┌──────────────────┐ ┌─────────────┐ ┌─────────────┐ ┌────────────┐
    │Premium Customer  │ │Basic Order  │ │Fraud Check  │ │US Regional │
    │Service           │ │Service      │ │Service      │ │Service     │
    │(VIP treatment)   │ │(Standard)   │ │(High-value) │ │(Local FC)  │
    └──────────────────┘ └─────────────┘ └─────────────┘ └────────────┘
```

## What You'll Learn

1. ✅ Route messages to different topics based on content
2. ✅ Implement producer-side routing logic
3. ✅ Design topic hierarchies for business domains
4. ✅ Understand Kafka's native routing capabilities
5. ✅ Compare routing vs. filtering approaches
6. ✅ Handle messages that match multiple criteria

## Implementation Details

### Producer (Smart Router)

Examines each order and routes based on business rules:

```python
def route_order(order):
    """Determine which topic(s) to send order to."""
    topics = []
    
    # Route by customer tier
    if order['customerTier'] in ['premium', 'vip']:
        topics.append('premium-orders')
    else:
        topics.append('basic-orders')
    
    # Also route high-value to fraud topic
    if order['amount'] > 1000:
        topics.append('high-value-orders')
    
    # Also route by region
    if order['region'] == 'US':
        topics.append('us-orders')
    
    return topics
```

**Key Decision**: Messages can be sent to **multiple topics** if they match multiple criteria (multicast routing).

### Routing Rules

1. **Customer Tier Routing** (Primary):
   - Premium/VIP → `premium-orders`
   - Basic → `basic-orders`

2. **Value-Based Routing** (Secondary):
   - Amount > $1000 → `high-value-orders` (for fraud checks)

3. **Regional Routing** (Secondary):
   - US orders → `us-orders` (for regional fulfillment)

### Consumers

Each consumer reads from **specific topic(s)**:

1. **Premium Service** → reads `premium-orders`
2. **Basic Service** → reads `basic-orders`
3. **Fraud Service** → reads `high-value-orders`
4. **Regional Service** → reads `us-orders`

**No filtering needed** - each consumer only receives relevant messages!

## Routing Strategies

### 1. Exclusive Routing (One Topic)
Message goes to exactly one topic based on primary criteria.
```python
if premium:
    send_to('premium-orders')
else:
    send_to('basic-orders')
```

### 2. Multicast Routing (Multiple Topics)
Message goes to multiple topics if it matches multiple criteria.
```python
topics = []
topics.append('premium-orders')  # Always goes here
if high_value:
    topics.append('high-value-orders')  # Also goes here
```

### 3. Hierarchical Routing
Topics organized by hierarchy:
```
orders/premium/us
orders/premium/eu
orders/basic/us
orders/basic/eu
```

This exercise uses **multicast routing** - orders can appear in multiple topics.

## Topic Design Considerations

### Good Topic Naming
```
✅ premium-orders          # Clear business domain
✅ high-value-orders       # Clear threshold
✅ us-regional-orders      # Clear geography

❌ orders-1               # Meaningless
❌ important-stuff        # Vague
❌ temp-orders-new        # Not permanent
```

### Topic Organization Patterns

**Pattern 1: By Business Domain**
```
customer-orders
inventory-updates
payment-transactions
```

**Pattern 2: By Priority/SLA**
```
critical-orders
standard-orders
batch-orders
```

**Pattern 3: By Processing Stage**
```
orders-new
orders-validated
orders-fulfilled
```

**This Exercise**: Combination of domain + priority + geography

## Prerequisites

- Completed Exercise 05 (Message Filter) for comparison
- Kafka cluster running
- kubectl configured
- Docker installed

## Quick Start

### 1. Build Images
```bash
docker build -t smart-order-router:latest ./producer
docker build -t premium-order-service:latest ./consumers/premium-service
docker build -t basic-order-service:latest ./consumers/basic-service
docker build -t fraud-check-service:latest ./consumers/fraud-service
docker build -t regional-order-service:latest ./consumers/regional-service
```

### 2. Deploy to Kubernetes
```bash
kubectl apply -f k8s/
```

### 3. Monitor Routing

**Producer logs show routing decisions:**
```bash
kubectl logs -f deployment/smart-order-router -n kafka
```

Expected output:
```
Order ORD-000001: $2,500, vip, US
  → Routing to: premium-orders, high-value-orders, us-orders
```

**Consumer logs show only relevant messages:**
```bash
kubectl logs -f deployment/premium-order-service -n kafka
kubectl logs -f deployment/fraud-check-service -n kafka
```

## Expected Behavior

### Producer Output
```
📦 Order ORD-000001: $2,500, vip, US
   → premium-orders (tier: vip)
   → high-value-orders (amount: $2,500)
   → us-orders (region: US)

📦 Order ORD-000002: $45, basic, EU
   → basic-orders (tier: basic)
```

### Premium Service (reads premium-orders)
```
✅ Processing VIP order ORD-000001 ($2,500)
   - Next-day shipping
   - Triple loyalty points
   - Dedicated support
```

### Fraud Service (reads high-value-orders)
```
🔍 Fraud check for order ORD-000001 ($2,500)
   - Customer history: clean
   - Velocity check: passed
   - Risk score: low
```

### Basic Service (reads basic-orders)
```
✅ Processing basic order ORD-000002 ($45)
   - Standard shipping
   - Normal processing
```

### Regional Service (reads us-orders)
```
🇺🇸 US order ORD-000001 routed to Dallas, TX fulfillment center
```

## Key Observations

1. **No Filtering at Consumer**: Each service only receives messages it needs
2. **Producer Complexity**: Routing logic centralized in producer
3. **Bandwidth Efficiency**: No wasted network traffic
4. **Clear Topics**: Each topic has clear business meaning
5. **Multicast**: Order ORD-000001 appears in 3 topics (premium, high-value, us)

## Testing Scenarios

### Scenario 1: Compare Topic Sizes
```bash
# Check how many messages in each topic
kubectl exec my-cluster-kafka-pool-0 -n kafka -- \
  kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic premium-orders

# Repeat for other topics
```

### Scenario 2: Consumer Simplicity
Notice consumers have NO filter logic - just process everything they receive.

### Scenario 3: Add New Topic
Easy to add new routing rule:
```python
if order['category'] == 'electronics':
    topics.append('electronics-orders')
```

Then deploy new consumer for electronics processing.

## Performance Comparison

### Message Filter (Exercise 05)
```
Producer: Simple (send all to one topic)
Network: High (all consumers get all messages)
Consumer: Complex (filter logic + processing)
```

### Content-Based Router (This Exercise)
```
Producer: Complex (routing logic)
Network: Low (consumers get only relevant messages)
Consumer: Simple (just process)
```

**Efficiency Example:**
- 100 orders/sec, 20% premium
- Message Filter: All consumers receive 100/sec, filter to 20/sec
- Content Router: Premium consumer receives 20/sec directly

**Network savings: 80%** for the premium consumer!

## Monitoring

### Producer Routing Metrics
```bash
kubectl logs deployment/smart-order-router -n kafka | grep "Routing summary"
```

Shows:
- Total orders produced
- Messages per topic
- Multicast percentage (orders going to multiple topics)

### Topic Size
```bash
kubectl exec my-cluster-kafka-pool-0 -n kafka -- \
  kafka-topics.sh --describe \
  --topic premium-orders \
  --bootstrap-server localhost:9092
```

### Consumer Lag Per Topic
```bash
kubectl exec my-cluster-kafka-pool-0 -n kafka -- \
  kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group premium-service-group
```

## Design Trade-offs

### Pros
- ✅ Bandwidth efficient
- ✅ Simple consumers (no filter logic)
- ✅ Clear topic organization
- ✅ Kafka-native pattern
- ✅ Easy to monitor (per-topic metrics)

### Cons
- ❌ Producer complexity (routing logic)
- ❌ More topics to manage
- ❌ Less flexible (changing routing requires producer changes)
- ❌ Multicast means duplicate storage

## When Messages Belong to Multiple Categories

**Problem**: Order is both premium AND high-value - where does it go?

**Solution 1: Duplicate** (This exercise)
- Send to both topics
- Storage cost: 2x
- Allows independent processing

**Solution 2: Base + Enrichment Topics**
- Base topic: `orders` (all orders)
- Enrichment topics: `premium-markers`, `high-value-markers`
- Consumers read base + relevant markers
- More complex but less duplication

**Solution 3: Single Topic + Headers**
- One topic with Kafka headers: `tier=premium`, `value=high`
- Consumers filter on headers
- Hybrid approach

This exercise uses **Solution 1** for simplicity and clarity.

## Common Issues

### Issue 1: Topic Explosion
**Symptom**: Too many topics (100+)
**Solution**: 
- Consolidate topics by business domain
- Use hierarchical naming
- Consider using message headers instead

### Issue 2: Routing Logic Centralization
**Symptom**: All routing logic in producer is hard to maintain
**Solution**:
- Extract routing rules to configuration file
- Use rule engine for complex routing
- Consider Kafka Streams for dynamic routing

### Issue 3: Late Decision on Routing
**Symptom**: Want to change routing without redeploying producer
**Solution**:
- Use Kafka Streams to re-route existing topic to new topics
- Implement dead letter topic + re-routing service

## Cleanup

```bash
kubectl delete -f k8s/
```

This deletes all topics and services.

## Next Steps

After completing this exercise:

1. **Exercise 07: Message Translator** - Transform message formats while routing
2. **Exercise 08: Claim Check** - Route based on metadata, store payloads externally
3. **Exercise 09: Splitter** - Split orders into line items with routing

## Discussion Questions

1. When would you use Content-Based Router vs. Message Filter?
2. How do you handle a message that belongs to 5 different topics?
3. What happens when routing rules change? How do you handle old messages?
4. Should routing logic be in producer or a separate routing service?
5. How would you implement dynamic routing rules without redeploying?

## Additional Resources

- [Enterprise Integration Patterns: Content-Based Router](https://www.enterpriseintegrationpatterns.com/patterns/messaging/ContentBasedRouter.html)
- [Kafka Topic Design Best Practices](https://www.confluent.io/blog/apache-kafka-topic-architecture/)
- [Kafka Streams for Routing](https://kafka.apache.org/documentation/streams/)

## Learning Outcomes

After this exercise, you should understand:
- ✅ Content-Based Router is the Kafka-native way to handle message types
- ✅ How to design topic hierarchies
- ✅ Producer-side routing logic and trade-offs
- ✅ Difference between routing and filtering
- ✅ When to use one topic vs. multiple topics
- ✅ How to handle multicast (one message, multiple topics)
- ✅ Topic naming and organization best practices

## Time to Complete
**Estimated**: 3 hours
- Setup: 20 minutes
- Implementation: 60 minutes
- Testing: 45 minutes
- Comparison with Exercise 05: 15 minutes
- Experimentation: 20 minutes
