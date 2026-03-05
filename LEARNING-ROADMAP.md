# Learning Roadmap: Kafka + Kubernetes + Enterprise Integration Patterns

## Your Learning Journey

This roadmap guides you through mastering Kafka on Kubernetes while learning Enterprise Integration Patterns from your book.

## Prerequisites (Week 0)

### Knowledge
- [ ] Basic Python programming
- [ ] Docker basics (images, containers, build)
- [ ] Basic understanding of messaging concepts
- [ ] Read chapters 1-3 of Enterprise Integration Patterns book

### Environment Setup
- [ ] Install Docker Desktop
- [ ] Install Kubernetes (minikube/kind/Docker Desktop)
- [ ] Install kubectl
- [ ] Follow [SETUP.md](SETUP.md) to deploy Kafka

**Time**: 1-2 days

## Phase 1: Foundational Patterns (Week 1-2)

### Goal
Understand basic Kafka concepts and simple patterns.

### Exercises
1. **Exercise 01: Message Channel** ⭐ START HERE
   - Your first producer and consumer
   - Understand topics and partitions
   - Deploy on Kubernetes
   - **Time**: 2-3 hours

2. **Exercise 02: Publish-Subscribe Channel**
   - Multiple independent consumers
   - Consumer groups concept
   - When to use pub-sub vs point-to-point
   - **Time**: 2-3 hours

3. **Exercise 03: Point-to-Point Channel**
   - Competing consumers
   - Load balancing across consumers
   - Consumer group coordination
   - **Time**: 2 hours

4. **Exercise 04: Dead Letter Channel** ⭐ IMPORTANT
   - Handle failures gracefully
   - Retry logic
   - DLQ inspection
   - **Time**: 3-4 hours

### Book Reading
- Chapter 3: Messaging Systems
- Chapter 4: Messaging Channels
- Chapter 5: Message Construction

### Checkpoint
- [ ] Can deploy producer/consumer on Kubernetes
- [ ] Understand consumer groups
- [ ] Can monitor Kafka topics
- [ ] Know how to handle failures

**Total Time**: 12-15 hours

## Phase 2: Message Processing (Week 3)

### Goal
Transform and route messages based on content.

### Exercises
5. **Exercise 05: Message Filter**
   - Filter events by criteria
   - Selective consumption
   - **Time**: 2 hours

6. **Exercise 06: Content-Based Router**
   - Route to different topics based on content
   - Producer-based routing (application code)
   - Understanding topic-based architecture
   - **Time**: 3 hours
   - **Note**: Kafka Streams can also do this - covered later (Exercise 21)

7. **Exercise 07: Message Translator + Schema Registry** ⭐ IMPORTANT
   - Transform message formats
   - JSON ↔ Avro conversion
   - Deploy Confluent Schema Registry
   - Schema evolution strategies (backward, forward, full compatibility)
   - Schema versioning in production
   - **Time**: 4-5 hours

8. **Exercise 08: Claim Check** ⭐ IMPORTANT
   - Store large payloads externally (Redis)
   - Keep Kafka messages small
   - **Time**: 3-4 hours

### Book Reading
- Chapter 6: Message Routing
- Chapter 7: Message Transformation

### Checkpoint
- [ ] Can route messages dynamically
- [ ] Understand message transformation
- [ ] Schema Registry deployed and working
- [ ] Can evolve schemas safely
- [ ] Know when to use external storage
- [ ] Redis integration working

**Total Time**: 13-16 hours

## Phase 3: Advanced Patterns (Week 4)

### Goal
Handle complex message processing scenarios.

### Exercises
9. **Exercise 09: Splitter**
   - Split composite messages
   - Parallel processing
   - **Time**: 2-3 hours

10. **Exercise 10: Aggregator**
    - Combine multiple messages
    - Correlation and completion
    - **Time**: 3-4 hours

11. **Exercise 11: Idempotent Consumer + Transactions** ⭐ CRITICAL
    - Prevent duplicate processing
    - Kafka transactions (transactional producer)
    - Exactly-once semantics (EOS)
    - Read committed isolation level
    - Hands-on: Atomic writes across multiple topics
    - **Time**: 4-5 hours

12. **Exercise 12: Competing Consumers**
    - Parallel processing patterns
    - Scaling consumers
    - **Time**: 2 hours

### Book Reading  
- Chapter 8: Message Endpoint
- Chapter 9: Message Processing Patterns

### Checkpoint
- [ ] Can aggregate messages from multiple sources
- [ ] Understand exactly-once processing
- [ ] Can implement Kafka transactions
- [ ] Know how to scale consumers
- [ ] Comfortable with complex flows

**Total Time**: 13-16 hours

## Phase 4: Complex Patterns (Week 5-6)

### Goal
Build sophisticated distributed systems.

### Exercises
13. **Exercise 13: Saga Pattern** ⭐ ADVANCED
    - Distributed transactions
    - Compensating transactions
    - **Time**: 6-8 hours

14. **Exercise 14: Event Sourcing + Compacted Topics** ⭐ ADVANCED
    - Event-driven state management
    - Complete audit trail
    - Time travel queries
    - Log compaction (cleanup.policy=compact)
    - Using compaction for state storage
    - Latest state per entity key
    - **Time**: 7-9 hours

15. **Exercise 15: CQRS**
    - Separate read/write models
    - Multiple projections
    - **Time**: 5-6 hours

16. **Exercise 16: Scatter-Gather**
    - Query multiple services
    - Aggregate results
    - **Time**: 4-5 hours

### Book Reading
- Chapter 10: Advanced Patterns
- Chapter 11: System Management Patterns

### Checkpoint
- [ ] Understand distributed transactions
- [ ] Can implement event sourcing
- [ ] Understand log compaction and when to use it
- [ ] Know CQRS benefits and trade-offs
- [ ] Comfortable with saga orchestration

**Total Time**: 22-27 hours

## Phase 5: Production Patterns (Week 7)

### Goal
Make your system production-ready.

### Exercises
17. **Exercise 17: Circuit Breaker**
    - Fault tolerance
    - Graceful degradation
    - **Time**: 3-4 hours

18. **Exercise 18: Retry with Backoff**
    - Resilient message processing
    - Exponential backoff
    - **Time**: 2-3 hours

19. **Exercise 19: Monitoring & Observability** ⭐ CRITICAL
    - Prometheus + Grafana
    - Kafka metrics
    - Consumer lag monitoring
    - Alerting
    - **Time**: 5-6 hours

20. **Exercise 20: Multi-tenant Kafka**
    - Resource quotas
    - Namespace isolation
    - Security
    - **Time**: 3-4 hours

21. **Exercise 21: Kafka Streams Introduction** ⭐ NEW PARADIGM
    - Revisit Exercise 06 with Kafka Streams
    - Stream processing vs producer/consumer
    - Branch/filter operations
    - Stateless transformations
    - **Time**: 4-5 hours

22. **Exercise 22: Kafka Connect** ⭐ CRITICAL
    - Deploy Kafka Connect cluster
    - Source connector (PostgreSQL with Debezium CDC)
    - Sink connector (Elasticsearch)
    - Custom connector configuration
    - Change Data Capture patterns
    - **Time**: 5-6 hours

23. **Exercise 23: Performance Tuning**
    - Producer tuning (batch.size, linger.ms, compression)
    - Consumer tuning (fetch.min.bytes, max.poll.records)
    - Partition strategies and key hashing
    - Monitoring performance metrics
    - Load testing with realistic workloads
    - **Time**: 3-4 hours

### Checkpoint
- [ ] System is monitored comprehensively
- [ ] Alerts configured
- [ ] Resilience patterns implemented
- [ ] Security best practices applied
- [ ] Understand when to use Streams vs producers/consumers
- [ ] Can set up Kafka Connect pipelines
- [ ] Know how to tune for performance

**Total Time**: 30-38 hours

## Phase 6: Complete Project (Week 8-10)

### Goal
Build a real-world system combining everything.

### Project: E-Commerce Order Processing
Follow [complete-project/README.md](complete-project/README.md)

**Phases**:
1. Core flow (orders → email)
2. Business logic (payment, inventory, fraud)
3. Saga coordination (distributed transaction)
4. Resilience (DLQ, idempotency, retries)
5. Monitoring & testing

### Checkpoint
- [ ] All services deployed
- [ ] End-to-end flow works
- [ ] Failure scenarios handled
- [ ] Monitoring dashboards working
- [ ] Load tested
- [ ] Documentation complete

**Total Time**: 30-40 hours

## Total Learning Time

| Phase | Hours | Weeks |
|-------|-------|-------|
| Prerequisites | 8-16 | 1 |
| Phase 1: Foundation | 12-15 | 1-2 |
| Phase 2: Processing | 13-16 | 1 |
| Phase 3: Advanced | 13-16 | 1 |
| Phase 4: Complex | 22-27 | 2 |
| Phase 5: Production | 30-38 | 1-2 |
| Phase 6: Project | 30-40 | 2-3 |
| **Total** | **128-168** | **10-12** |

## Learning Tips

### 1. Follow the Order
Exercises build on each other. Don't skip ahead.

### 2. Hands-On First
Run the code before reading theory. See it work, then understand why.

### 3. Break Things
- Stop a service and see what happens
- Send bad data
- Scale to 10 replicas
- Experiment!

### 4. Read Logs
Most debugging happens by reading logs. Get comfortable with:
```bash
kubectl logs -f deployment/my-service -n kafka
```

### 5. Map to Book Patterns
After each exercise, find the pattern in your book and read the corresponding chapter.

### 6. Take Notes
Document:
- What you learned
- What broke
- How you fixed it
- Questions for later

### 7. Join Communities
- [Confluent Community Slack](https://slackpass.io/confluentcommunity)
- [Kubernetes Slack](https://slack.k8s.io/)
- [r/apachekafka](https://reddit.com/r/apachekafka)

## Common Mistakes to Avoid

### ❌ Don't
1. Skip error handling ("I'll add it later")
2. Ignore consumer lag
3. Process messages synchronously if slow
4. Use default configurations in production
5. Skip monitoring until problems occur
6. Try to learn everything at once

### ✅ Do
1. Handle failures from the start
2. Monitor lag proactively
3. Use backpressure and async processing
4. Tune configurations for your workload
5. Add monitoring early
6. Master one pattern before moving on

## Recommended Reading Order

1. **Enterprise Integration Patterns** (your book)
   - Read relevant chapters as you do exercises

2. **Designing Data-Intensive Applications** by Martin Kleppmann
   - After Phase 3 (covers distributed systems deeply)

3. **Kafka: The Definitive Guide** by Neha Narkhede
   - After Phase 2 (deep dive into Kafka)

4. **Kubernetes Patterns** by Bilgin Ibryam
   - After Phase 1 (K8s design patterns)

## What's Next After Completion?

### Advanced Topics
- [ ] **Kafka Streams (Advanced)**: Stateful processing, windowing, joins (covered basics in Ex 21)
- [ ] ksqlDB for SQL on streams
- [ ] **Kafka Connect (Advanced)**: Custom connectors, SMTs (covered basics in Ex 22)
- [ ] Multi-DC replication with MirrorMaker 2
- [ ] Security: mTLS, SASL, ACLs (covered basics in Ex 20)
- [ ] **Schema Registry (Advanced)**: Schema references, compatibility modes (covered basics in Ex 07)
- [ ] Tiered storage for cost optimization
- [ ] **Advanced Performance**: Rack awareness, replica placement, throttling

### Other Technologies
- [ ] **Apache Flink**: Advanced stream processing
- [ ] **Debezium**: Change data capture (CDC)
- [ ] **Pulsar**: Alternative to Kafka
- [ ] **NATS**: Lightweight messaging
- [ ] **RabbitMQ**: Traditional message broker
- [ ] **gRPC**: Modern RPC framework
- [ ] **Istio**: Service mesh

### Certifications
- [ ] **Confluent Kafka Certification**
- [ ] **CKAD** (Certified Kubernetes Application Developer)
- [ ] **CKA** (Certified Kubernetes Administrator)

## Success Metrics

You'll know you've mastered this when you can:

✅ Design a Kafka-based architecture from scratch  
✅ Choose the right integration pattern for any scenario  
✅ Deploy and manage Kafka on Kubernetes  
✅ Debug production issues using logs and metrics  
✅ Handle failures gracefully  
✅ Scale services based on load  
✅ Monitor and alert on key metrics  
✅ Explain trade-offs to stakeholders  

## Getting Help

### Stuck on an Exercise?
1. Check the exercise README carefully
2. Read the error messages (they usually tell you what's wrong)
3. Check pod logs: `kubectl logs <pod-name> -n kafka`
4. Verify prerequisites: Is Kafka running? Topic created?
5. Search GitHub issues or Stack Overflow
6. Ask in Slack communities

### Common Issues
See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for solutions to common problems.

## Track Your Progress

Copy this checklist to track your journey:

```markdown
## My Progress

### Phase 1: Foundation
- [ ] Exercise 01: Message Channel
- [ ] Exercise 02: Publish-Subscribe
- [ ] Exercise 03: Point-to-Point
- [ ] Exercise 04: Dead Letter Channel

### Phase 2: Processing
- [ ] Exercise 05: Message Filter
- [ ] Exercise 06: Content-Based Router
- [ ] Exercise 07: Message Translator + Schema Registry
- [ ] Exercise 08: Claim Check

### Phase 3: Advanced
- [ ] Exercise 09: Splitter
- [ ] Exercise 10: Aggregator
- [ ] Exercise 11: Idempotent Consumer + Transactions
- [ ] Exercise 12: Competing Consumers

### Phase 4: Complex
- [ ] Exercise 13: Saga Pattern
- [ ] Exercise 14: Event Sourcing + Compacted Topics
- [ ] Exercise 15: CQRS
- [ ] Exercise 16: Scatter-Gather

### Phase 5: Production
- [ ] Exercise 17: Circuit Breaker
- [ ] Exercise 18: Retry with Backoff
- [ ] Exercise 19: Monitoring
- [ ] Exercise 20: Multi-tenant Kafka
- [ ] Exercise 21: Kafka Streams Intro
- [ ] Exercise 22: Kafka Connect
- [ ] Exercise 23: Performance Tuning

### Phase 6: Complete Project
- [ ] Phase 1: Core Flow
- [ ] Phase 2: Business Logic
- [ ] Phase 3: Saga
- [ ] Phase 4: Resilience
- [ ] Phase 5: Monitoring & Testing
```

## You've Got This! 🚀

This is a comprehensive learning path. Don't rush. Take your time with each exercise. The goal is deep understanding, not just completion.

Happy learning! 🎉
