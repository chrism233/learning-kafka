# Exercise 03: Point-to-Point Channel (Competing Consumers)

## 🎯 Enterprise Integration Pattern: Point-to-Point Channel

**Problem**: How can we perform parallel processing of messages while ensuring each message is processed exactly once?

**Solution**: Use a Point-to-Point Channel where multiple consumers in the SAME consumer group compete to process messages. Kafka distributes messages across consumers for load balancing.

**Difficulty**: ⭐⭐☆☆☆ (Beginner)  
**Time**: 45-60 minutes  
**Prerequisites**: Exercise 02 completed

## 📚 Pattern Overview

In a **Point-to-Point Channel**, multiple consumer instances share the workload. Each message is delivered to **only ONE consumer** in the group. This provides:

- **Load Balancing**: Messages distributed across consumers
- **Fault Tolerance**: If one consumer fails, others continue
- **Horizontal Scaling**: Add more consumers to increase throughput

**Key Concept**: Multiple consumers with the SAME group ID implement point-to-point/competing consumers.

```
                     Consumer 1 ──> [Processes msg 1, 4, 7]
                    /
[Producer] → Topic ── Consumer 2 ──> [Processes msg 2, 5, 8]
                    \
                     Consumer 3 ──> [Processes msg 3, 6, 9]
                     
         All in SAME consumer group!
```

## 📊 Architecture

```
┌─────────────┐
│  Producer   │
│ (Job Queue) │
└──────┬──────┘
       │
       ▼
┌──────────────────────────────┐
│   job-processing-topic       │
│   (3 partitions)             │
└──────┬────────┬──────┬───────┘
       │        │      │
       ▼        ▼      ▼
   ┌───────┬───────┬───────┐
   │ P0    │ P1    │ P2    │  Partitions
   └───┬───┴───┬───┴───┬───┘
       │       │       │
       ▼       ▼       ▼
   ┌──────────────────────────┐
   │  Consumer Group:         │
   │  "job-processor-group"   │
   │                          │
   │  ┌────────┐  ┌────────┐ │
   │  │Worker 1│  │Worker 2│ │  Competing!
   │  │(P0,P1) │  │(P2)    │ │
   │  └────────┘  └────────┘ │
   └──────────────────────────┘
```

**Partition Assignment**:
- Kafka assigns partitions to consumers
- Each partition assigned to ONE consumer
- If consumers ≤ partitions: distribution is balanced
- If consumers > partitions: some idle

## 🆚 Point-to-Point vs Publish-Subscribe

| Aspect | Point-to-Point (Exercise 03) | Publish-Subscribe (Exercise 02) |
|--------|------------------------------|--------------------------------|
| Consumer Groups | **Same group** | **Different groups** |
| Message Delivery | ONE consumer gets each message | ALL consumers get each message |
| Use Case | Load balancing | Broadcasting |
| Scaling | Add consumers to same group | Add new consumer groups |
| Example | Job processing | Event notifications |

## 🚀 Getting Started

### Step 1: Create Project Structure

```bash
cd kafka/exercises/03-point-to-point

# Create directory structure
mkdir -p producer
mkdir -p consumer
mkdir -p k8s
```

### Step 2: Deploy Kafka Topic

```bash
kubectl apply -f k8s/01-topic.yaml
```

### Step 3: Deploy Producer

```bash
kubectl apply -f k8s/02-producer.yaml
```

### Step 4: Deploy Multiple Consumer Replicas

```bash
kubectl apply -f k8s/03-consumer.yaml

# Scale to 3 replicas for load balancing
kubectl scale deployment job-consumer --replicas=3 -n kafka
```

### Step 5: Verify Deployment

```bash
# Check all pods running
kubectl get pods -n kafka | grep -E 'job-producer|job-consumer'

# Should see: 1 producer + 3 consumer pods
```

---

## 📝 Implementation Details

### Producer: Job Queue

The producer simulates a job queue system, publishing various job types:
- Image processing
- Report generation
- Data export
- Email batch sending

**Message Format**:
```json
{
  "jobId": "JOB-00001",
  "jobType": "image-processing",
  "priority": "high",
  "payload": {
    "imageUrl": "https://example.com/image.jpg",
    "operations": ["resize", "compress", "watermark"]
  },
  "createdAt": "2026-03-01T10:30:00Z"
}
```

### Consumer: Job Processor Workers

Multiple consumer instances (workers) compete to process jobs:
- **Consumer Group**: `job-processor-group` (all workers in same group)
- **Purpose**: Process jobs in parallel
- **Load Balancing**: Kafka distributes jobs across workers
- **Processing Time**: Simulates work (1-3 seconds per job)

---

## 🧪 Testing

### Automated Testing

```bash
# PowerShell
.\test.ps1

# Bash
bash test.sh
```

### Manual Testing

```bash
# Monitor all consumer pods
kubectl get pods -n kafka -l app=job-consumer -w

# View logs from each consumer with pod name
kubectl logs -f <pod-name> -n kafka

# Watch distribution of jobs across consumers
for pod in $(kubectl get pods -n kafka -l app=job-consumer -o name); do
  echo "=== $pod ===" 
  kubectl logs $pod -n kafka --tail=5 | grep "Processing job"
done
```

### Validation Checklist

- [ ] Each job processed by exactly ONE consumer
- [ ] Jobs distributed across all consumers
- [ ] Consumers handle different partitions
- [ ] Stopping one consumer reassigns its partitions
- [ ] Total messages = sum of messages across all consumers

---

## 🔬 Experiments

### Experiment 1: Load Balancing

Observe how jobs are distributed:

```bash
# Start with 1 consumer
kubectl scale deployment job-consumer --replicas=1 -n kafka

# Wait 30 seconds, observe single consumer processes all jobs

# Scale to 3 consumers
kubectl scale deployment job-consumer --replicas=3 -n kafka

# Observe jobs now distributed across 3 consumers
# Each consumer processes ~33% of jobs
```

**Expected Result**: Jobs evenly distributed across all 3 consumers.

### Experiment 2: Fault Tolerance

```bash
# Start with 3 consumers
kubectl scale deployment job-consumer --replicas=3 -n kafka

# Identify consumers and their partitions
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-processor-group

# Kill one consumer pod
kubectl delete pod <consumer-pod-name> -n kafka

# Watch rebalancing happen
# Remaining consumers take over the failed consumer's partitions
# No job loss - processing continues!
```

**Expected Result**: 
1. Rebalancing occurs (5-10 seconds)
2. Remaining 2 consumers split the 3 partitions
3. Processing continues without message loss

### Experiment 3: Scaling Throughput

```bash
# Increase job production rate
kubectl set env deployment/job-producer PRODUCE_INTERVAL=1 -n kafka

# Watch consumer lag build up
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-processor-group

# Scale consumers to handle load
kubectl scale deployment job-consumer --replicas=5 -n kafka

# Watch lag decrease
# (Note: 3 partitions = max 3 consumers effective, 2 will be idle)
```

**Key Learning**: Consumers > Partitions = Idle consumers!

### Experiment 4: Partition Assignment

```bash
# With 3 partitions and different consumer counts, observe assignment

# 1 consumer → gets all 3 partitions
kubectl scale deployment job-consumer --replicas=1 -n kafka
# Check: consumer assigned [0, 1, 2]

# 2 consumers → uneven split
kubectl scale deployment job-consumer --replicas=2 -n kafka  
# Check: consumer1 [0, 1], consumer2 [2]

# 3 consumers → perfect balance
kubectl scale deployment job-consumer --replicas=3 -n kafka
# Check: consumer1 [0], consumer2 [1], consumer3 [2]

# 5 consumers → 2 idle
kubectl scale deployment job-consumer --replicas=5 -n kafka
# Check: 3 consumers assigned [0], [1], [2]; 2 consumers idle
```

### Experiment 5: Message Ordering

```bash
# Produce 10 jobs with same key (go to same partition)
kubectl exec -it deployment/job-producer -n kafka -- python -c "
from producer import send_job_with_key
for i in range(10):
    send_job_with_key('customer-123', i)
"

# Check logs - should show ONE consumer processed all 10 in order
# Partition-level ordering guaranteed!
```

---

## 📊 Monitoring

### Check Consumer Group Details

```bash
# View consumer group membership
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-processor-group
```

**Output shows**:
- `CONSUMER-ID`: Which consumer instance
- `PARTITION`: Which partition assigned
- `CURRENT-OFFSET`: Last read position
- `LOG-END-OFFSET`: Latest message
- `LAG`: Messages behind

### Monitor Consumer Lag

```bash
# Watch lag in real-time
watch -n 2 'kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-processor-group'
```

### View Topic Partitions

```bash
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic job-processing
```

---

## 🎓 Key Concepts Explained

### Consumer Group Coordination

Kafka manages consumer group membership:

1. **Heartbeat**: Consumers send heartbeats to Kafka
2. **Session Timeout**: If no heartbeat → consumer considered dead
3. **Rebalance**: Redistribute partitions when members change
4. **Group Coordinator**: Kafka broker managing group

### Partition Assignment Strategies

Kafka supports multiple strategies:

**Range Assignor** (default):
```
Topic: 3 partitions [P0, P1, P2]
Consumers: 2

Consumer1 → [P0, P1]
Consumer2 → [P2]
```

**Round Robin**:
```
Topic: 6 partitions [P0-P5]  
Consumers: 2

Consumer1 → [P0, P2, P4]
Consumer2 → [P1, P3, P5]
```

**Sticky**: Minimizes partition movement during rebalancing

### Rebalancing

**When it happens**:
- Consumer joins group
- Consumer leaves group (crash or shutdown)
- Consumer considered dead (no heartbeat)
- Partitions added to topic

**During rebalance**:
- Message processing pauses
- Partitions reassigned
- Consumers resume with new assignments

**Rebalance time**: 5-30 seconds typically

### Consumer Lag

**Lag** = Messages produced but not yet consumed

```
Producer at offset: 1000
Consumer at offset:  850
Lag:                 150 messages
```

**Healthy**: Lag = 0 or small and stable  
**Problem**: Lag growing → consumer can't keep up  
**Solution**: Scale consumers or optimize processing

---

## 🌍 Real-World Use Cases

### Background Job Processing
```
Job Queue
  ├─→ Worker 1: Process job 1, 4, 7
  ├─→ Worker 2: Process job 2, 5, 8
  └─→ Worker 3: Process job 3, 6, 9

Use case: Video transcoding, image processing, report generation
```

### Order Fulfillment
```
Orders Topic
  ├─→ Fulfillment Worker 1: Ships orders from P0
  ├─→ Fulfillment Worker 2: Ships orders from P1
  └─→ Fulfillment Worker 3: Ships orders from P2

Use case: E-commerce order processing
```

### ETL Pipeline
```
Data Ingestion Topic
  ├─→ ETL Worker 1: Transform batch 1
  ├─→ ETL Worker 2: Transform batch 2
  └─→ ETL Worker 3: Transform batch 3

Use case: Data warehouse loading, CDC processing
```

### Payment Processing
```
Payment Requests
  ├─→ Payment Processor 1: Process payments from P0
  └─→ Payment Processor 2: Process payments from P1

Use case: Financial transactions (fewer consumers for control)
```

---

## ❓ Deep Dive Questions

### Q1: When to use Point-to-Point vs Publish-Subscribe?

**Use Point-to-Point when**:
- Only one consumer should process each message
- Need load balancing across workers
- Processing is expensive/slow
- Example: Job queue, order fulfillment

**Use Publish-Subscribe when**:
- Multiple systems need same data
- Each system does different processing
- Broadcasting events
- Example: Order placed → email, analytics, inventory

### Q2: How many consumers should I run?

**Rules of thumb**:
- Start with: Consumers = Partitions
- Monitor lag: If growing, add consumers
- Max useful: Consumers ≤ Partitions (extras idle)
- Consider: Processing time, throughput needs

**Example**:
- Topic: 6 partitions
- Processing: 100ms per message
- Throughput: 1000 msg/sec needed
- Calculation: 6 consumers × 10 msg/sec = 60 msg/sec
- Solution: Need 18 partitions + 18 consumers

### Q3: What if partitions < consumers?

**Idle consumers**: Consumers > partitions = some sit idle

```
3 partitions, 5 consumers:
Consumer1 → [P0]  ✅ Working
Consumer2 → [P1]  ✅ Working
Consumer3 → [P2]  ✅ Working
Consumer4 → []    ❌ Idle
Consumer5 → []    ❌ Idle
```

**Solution**: Increase partitions (can't decrease easily)

### Q4: How to guarantee message ordering?

**Partition-level ordering**:
- Messages in SAME partition are ordered
- Use message key to control partition assignment
- Same key → same partition → same consumer → ordered

**Example**:
```python
# All orders for customer-123 go to same partition
producer.send(
    'orders',
    key='customer-123',  # Same key = same partition
    value=order_data
)
```

**Global ordering**:
- Use 1 partition (limits scalability)
- Or use sequence numbers in application logic

### Q5: What happens during rebalancing?

**Rebalance triggers**:
- Consumer joins/leaves
- Consumer crashes (no heartbeat)
- Partitions added

**During rebalance**:
1. All consumers stop processing
2. Kafka reassigns partitions
3. Consumers resume with new assignments

**Impact**:
- Processing pause (5-30 seconds)
- Possible duplicate processing if offset not committed
- More consumers = longer rebalance

**Minimize impact**:
- Commit offsets frequently
- Use cooperative sticky assignor
- Avoid frequent consumer restarts

### Q6: How to handle slow consumers?

**Problem**: One consumer slow → that partition lags

**Symptoms**:
```
Consumer1 → P0 (lag: 10)     ✅ Healthy
Consumer2 → P1 (lag: 10)     ✅ Healthy  
Consumer3 → P2 (lag: 1000)   ❌ Problem!
```

**Solutions**:
1. **Optimize processing**: Make consumer faster
2. **Increase partitions**: More parallel processing
3. **Batch processing**: Process multiple messages together
4. **Async processing**: Don't block on I/O
5. **Investigate**: Why is this consumer slow?

---

## 🐛 Troubleshooting

### Problem: Consumers not sharing load

**Symptoms**: One consumer processes all messages, others idle

**Check 1**: Same consumer group?
```bash
kubectl logs deployment/job-consumer -n kafka | grep "group_id"
# All should show "job-processor-group"
```

**Check 2**: Enough partitions?
```bash
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic job-processing
# Should show 3 partitions
```

**Solution**: Verify all consumers use same group ID

### Problem: Rebalancing loops

**Symptoms**: Consumers constantly rebalancing, no processing

**Check**: `max.poll.interval.ms` too low
```python
# Increase if processing takes long
consumer = KafkaConsumer(
    max_poll_interval_ms=600000  # 10 minutes
)
```

**Check**: Consumer taking too long
- Optimize processing logic
- Process in batches
- Don't do synchronous I/O

### Problem: Messages processed twice

**Cause**: Consumer crashed before committing offset

**Solution**: Implement idempotent processing
```python
processed_ids = set()  # Or database

for message in consumer:
    job_id = message.value['jobId']
    
    if job_id in processed_ids:
        continue  # Skip duplicate
    
    process_job(message.value)
    processed_ids.add(job_id)
    
    consumer.commit()  # Commit after processing
```

### Problem: High consumer lag

**Symptoms**: `LAG` column growing in consumer groups

**Diagnosis**:
```bash
# Check lag trend
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-processor-group
```

**Solutions**:
1. Scale consumers: `kubectl scale deployment job-consumer --replicas=5`
2. Increase partitions (requires recreation)
3. Optimize consumer processing
4. Check consumer health/errors

---

## 🎯 Success Criteria

You've completed this exercise when:

- [ ] Multiple consumers run in same consumer group
- [ ] Jobs distributed across all consumers
- [ ] Each job processed by exactly ONE consumer
- [ ] Stopping consumer triggers rebalancing
- [ ] Partitions reassigned to remaining consumers
- [ ] No message loss during consumer failures
- [ ] Can explain partition assignment
- [ ] Can scale consumers based on lag

---

## 🔄 Cleanup

```bash
# Delete all resources
kubectl delete -f k8s/

# Verify cleanup
kubectl get pods -n kafka | grep -E 'job-producer|job-consumer'
```

---

## 📚 Additional Resources

- [Kafka Consumer Groups](https://kafka.apache.org/documentation/#consumerconfigs_group.id)
- [Partition Assignment Strategies](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy)
- [Point-to-Point Channel Pattern](https://www.enterpriseintegrationpatterns.com/patterns/messaging/PointToPointChannel.html)
- [Competing Consumers Pattern](https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html)

---

## 🚀 Next Steps

**Exercise 04**: Dead Letter Channel

Learn how to handle messages that fail processing, implementing retry logic and dead letter queues.

---

## 💡 Key Takeaways

1. **Same consumer group** = competing consumers (point-to-point)
2. **Load balancing** is automatic via partition assignment
3. **Fault tolerance** through rebalancing when consumers fail
4. **Max parallelism** = number of partitions
5. **Partition ordering** is preserved, not global ordering
6. **Scaling** by adding consumers (up to partition count)
7. **Rebalancing** causes brief processing pause

---

**Pattern Mastered**: ✅ Point-to-Point Channel (Competing Consumers)

You now understand how to build scalable, fault-tolerant message processing systems with Kafka consumer groups!
