# Exercise 04: Dead Letter Channel

## Enterprise Integration Pattern: Dead Letter Channel

**Problem**: What happens to messages that can't be processed successfully?

**Solution**: Route failed messages to a Dead Letter Channel so they can be inspected, fixed, and reprocessed without blocking the main flow.

## Pattern Overview

When a message can't be processed (bad format, business rule failure, downstream service unavailable), don't lose it or keep retrying forever. Send it to a dead letter queue (DLQ) for later investigation.

```
                     ┌──> [Success] ──> Process
                     │
[Messages] ──> Topic ┤
                     │
                     └──> [Failed] ──> Dead Letter Topic
                                            │
                                            ▼
                                       [Inspector]
```

## Learning Objectives

- Implement retry logic with exponential backoff
- Route failed messages to a DLQ
- Monitor and inspect failed messages
- Understand different failure scenarios
- Implement message reprocessing

## Architecture

```
┌──────────────┐       ┌─────────────────┐       ┌────────────────┐
│   Producer   │──────>│  orders-topic   │──────>│   Consumer     │
│              │       └─────────────────┘       │  (retry 3x)    │
└──────────────┘                                  └───┬────────────┘
                                                      │
                                                      │ Failure after retries
                                                      ▼
                                          ┌─────────────────────┐
                                          │  orders-dlq-topic   │
                                          └──────────┬──────────┘
                                                      │
                                                      ▼
                                          ┌─────────────────────┐
                                          │  DLQ Inspector      │
                                          │  (Human Review)     │
                                          └─────────────────────┘
```

## Failure Scenarios

The consumer will encounter these issues:

1. **Malformed JSON** - Can't deserialize
2. **Missing required fields** - Schema validation fails
3. **Business rule violation** - Invalid quantity or price
4. **Downstream service failure** - External API call fails

## Implementation Tasks

### 1. Producer

Sends both good and bad messages:
- Valid orders
- Invalid JSON
- Missing fields
- Negative quantities

### 2. Consumer with Retry Logic

- Try to process message
- On failure, retry with exponential backoff (3 attempts)
- After 3 failures, send to DLQ
- Include error details in DLQ message

### 3. DLQ Inspector

- Reads from DLQ topic
- Logs failure reasons
- Provides insights for fixing issues

## Message Metadata in DLQ

```json
{
  "originalMessage": {...},
  "failureReason": "Invalid quantity: -5",
  "attemptCount": 3,
  "firstFailureTime": "2026-02-28T10:00:00Z",
  "lastFailureTime": "2026-02-28T10:00:30Z",
  "errorStackTrace": "...",
  "sourceConsumerGroup": "order-processor"
}
```

## Real-World Use Cases

- Payment processing failures → review and retry
- Email delivery failures → inspect and resend
- Data validation errors → fix and reprocess
- External API timeouts → investigate and replay
- Poison messages → quarantine and analyze

## Files

- `k8s/01-topics.yaml` - Main topic + DLQ topic
- `producer/app.py` - Sends good and bad messages
- `consumer/app.py` - Consumer with retry logic and DLQ
- `dlq-inspector/app.py` - DLQ monitor
- `k8s/02-deployments.yaml` - All deployments
- `test.sh` - Testing script

## Testing

```bash
# Run the test
bash test.sh

# Watch consumer logs (see retries)
kubectl logs -f deployment/order-consumer -n kafka

# Watch DLQ inspector (see failed messages)
kubectl logs -f deployment/dlq-inspector -n kafka

# Check DLQ topic messages
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders-dlq-topic \
  --from-beginning
```

## Success Criteria

- [ ] Valid messages processed successfully
- [ ] Invalid messages retry 3 times
- [ ] Failed messages appear in DLQ
- [ ] DLQ messages include error details
- [ ] Main processing continues despite failures

## Advanced Exercise

Implement a **DLQ Reprocessor**:
1. Read messages from DLQ
2. Attempt to fix common issues automatically
3. Republish fixed messages to original topic
4. Send unfixable messages to a human review queue

## Monitoring Metrics

Track these metrics:
- Success rate
- Retry attempts per message
- DLQ message count
- Top failure reasons
- Time to DLQ (how long until message fails)

## Next Steps

Exercise 05: Message Filter

## Questions to Consider

1. How long should you keep messages in the DLQ?
2. Should you alert on DLQ messages immediately?
3. What's the right number of retries?
4. How do you prevent the same message from failing repeatedly?
5. Should retries be synchronous or async?
