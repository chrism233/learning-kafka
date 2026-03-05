# Exercise 01: Message Channel

## Enterprise Integration Pattern: Message Channel

**Problem**: How does one application communicate with another using messaging?

**Solution**: Connect the applications using a Message Channel, where one application writes information to the channel and the other reads from it.

## Pattern Overview

The Message Channel is the most fundamental pattern. It's a virtual pipe that connects a sender to a receiver. In Kafka, a topic serves as a message channel.

```
[Producer] ---> [Kafka Topic] ---> [Consumer]
```

## Learning Objectives

- Set up a basic Kafka topic
- Create a simple producer that sends messages
- Create a simple consumer that receives messages
- Deploy both on Kubernetes
- Verify message flow

## Prerequisites

Before starting this exercise, ensure you have:

- Kubernetes cluster running (minikube, kind, or Docker Desktop)
- Strimzi Kafka operator installed in the `kafka` namespace
- Kafka cluster named `my-cluster` running in the `kafka` namespace

See the main [SETUP.md](../../SETUP.md) guide for installation instructions.

## Architecture

```
┌─────────────┐      ┌──────────────┐      ┌─────────────┐
│  Producer   │─────>│ orders-topic │─────>│  Consumer   │
│   (Pod)     │      │   (Kafka)    │      │   (Pod)     │
└─────────────┘      └──────────────┘      └─────────────┘
```

## Implementation Tasks

### 0. Create Namespace

Create a dedicated namespace for the exercise resources:

**Option A: Declarative (using YAML)**
```bash
kubectl apply -f k8s/00-namespace.yaml
```

**Option B: Imperative (using kubectl command)**
```bash
# Create namespace directly
kubectl create namespace kafka-exercises
kubectl label namespace kafka-exercises name=kafka-exercises purpose=learning
```

**Option C: Generate YAML from kubectl (CKAD exam technique)**
```bash
# Generate the YAML file without creating the namespace
kubectl create namespace kafka-exercises --dry-run=client -o yaml > k8s/00-namespace.yaml

# Edit the file to add labels
vim k8s/00-namespace.yaml

# Then apply
kubectl apply -f k8s/00-namespace.yaml
```

> **Learning Note**: Option A (declarative) is best for production and version control. Option B (imperative) is fastest for one-time tasks. Option C (generate YAML) is the **CKAD exam approach** - use `--dry-run=client -o yaml` to create templates quickly, edit them, then apply. This is **3x faster** than writing YAML from scratch!

**Note**: This creates the `kafka-exercises` namespace for our application workloads (producer, consumer). The Kafka cluster and topics run in the `kafka` namespace. This separation follows Kubernetes best practices for isolating infrastructure from applications.

### 1. Create the Kafka Topic

Create the topic in the Kafka cluster:

**Option A: Declarative (using Strimzi KafkaTopic CRD)**
```bash
kubectl apply -f k8s/01-topic.yaml
```

**Option B: Imperative (using Kafka CLI tools)**
```bash
# Create topic using kafka-topics command
kubectl -n kafka run kafka-topics -ti --image=quay.io/strimzi/kafka:0.38.0-kafka-3.7.0 --rm=true --restart=Never -- \
  bin/kafka-topics.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 \
  --create --topic orders-topic \
  --partitions 3 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config segment.bytes=1073741824
```

> **Learning Note**: Option A (declarative) is the recommended approach with Strimzi as it enables GitOps and Kubernetes-native management. Option B (imperative) uses native Kafka CLI tools directly - useful when you need quick topic creation or when working with non-Strimzi Kafka clusters.

### 2. Deploy Producer

The producer sends order events every 5 seconds:
```json
{
  "orderId": "12345",
  "customerId": "cust-001",
  "product": "laptop",
  "quantity": 1,
  "timestamp": "2026-02-28T10:00:00Z"
}
```

**Option A: Declarative (using pre-built YAML)**
```bash
kubectl apply -f k8s/02-producer.yaml
```

**Option B: Imperative (CKAD exam approach)**
```bash
# Generate deployment YAML from scratch
kubectl create deployment order-producer \
  --image=order-producer:latest \
  --replicas=1 \
  --namespace=kafka-exercises \
  --dry-run=client -o yaml > k8s/02-producer.yaml

# Edit the file to add:
# - Environment variables (KAFKA_BOOTSTRAP_SERVERS, TOPIC_NAME)
# - Resource limits
# - imagePullPolicy: Never
# - Labels

# Then apply
kubectl apply -f k8s/02-producer.yaml
```

> **CKAD Tip**: In the exam, you'll generate base YAML with `kubectl create --dry-run=client -o yaml`, then edit it quickly with `vim` or `nano`. Practice using `kubectl set env deployment/order-producer KEY=value` to add env vars faster!

### 3. Deploy Consumer

**Option A: Declarative**
```bash
kubectl apply -f k8s/03-consumer.yaml
```

**Option B: Imperative (CKAD approach)**
```bash
# Generate consumer deployment
kubectl create deployment order-consumer \
  --image=order-consumer:latest \
  --replicas=1 \
  --namespace=kafka-exercises \
  --dry-run=client -o yaml > k8s/03-consumer.yaml

# Edit to add environment variables, then apply
kubectl apply -f k8s/03-consumer.yaml

# Add environment variables imperatively (faster in exam!)
kubectl set env deployment/order-consumer \
  KAFKA_BOOTSTRAP_SERVERS=my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092 \
  TOPIC_NAME=orders-topic \
  GROUP_ID=order-consumer-group \
  -n kafka-exercises
```

> **CKAD Tip**: Use `kubectl set env`, `kubectl set image`, `kubectl set resources` to modify deployments quickly without editing YAML!

### 4. Verify

Check logs to see messages flowing from producer to consumer.

## Polyglot Implementations (Python, Go, Rust)

This exercise includes the **same producer/consumer** in three languages so you can compare idioms side-by-side. All three produce identical JSON messages and are fully interoperable — a Go producer's messages can be consumed by the Rust consumer, etc.

### Why these three?

| | Python | Go | Rust |
|---|---|---|---|
| **Docker image** | ~150 MB | ~10 MB (`scratch`) | ~30 MB (`debian-slim`) |
| **Memory at runtime** | ~50 MB | ~10 MB | ~5 MB |
| **Startup time** | ~2 s | instant | instant |
| **Kafka library** | `kafka-python` | `segmentio/kafka-go` | `rdkafka` (librdkafka) |
| **Best for** | Prototyping, data | Cloud-native services | High-throughput, latency-critical |

### Running a specific language

```powershell
# Deploy all three side-by-side
.\test-polyglot.ps1

# Or pick one
.\test-polyglot.ps1 -Lang go
.\test-polyglot.ps1 -Lang rust
.\test-polyglot.ps1 -Lang python
```

### Compare image sizes (fun exercise!)

```bash
docker images | grep order-producer
# order-producer         latest   ...   ~150MB   (Python)
# order-producer-go      latest   ...   ~10MB    (Go)
# order-producer-rust    latest   ...   ~30MB    (Rust)
```

### Key differences to study

**Go** — Notice how Go uses `context.Context` for cancellation, struct tags for JSON mapping, and goroutines for signal handling. The `Writer`/`Reader` API from `kafka-go` is intentionally simple.

**Rust** — Notice ownership (`&order.order_id`), the `serde` derive macros for zero-cost JSON serialization, and `async/await` with `tokio`. `rdkafka` wraps the same C library that Confluent's official clients use.

**Python** — Stays the simplest and most readable. Great for understanding the *pattern*; then look at Go/Rust for production-grade approaches.

## Real-World Use Cases

- Order processing systems
- Log aggregation
- IoT sensor data collection
- User activity tracking
- Notification systems

## Files

### Python (default)
- `producer/app.py` - Python producer application
- `producer/Dockerfile` - Producer container image
- `consumer/app.py` - Python consumer application
- `consumer/Dockerfile` - Consumer container image
- `k8s/02-producer.yaml` - Producer deployment
- `k8s/03-consumer.yaml` - Consumer deployment

### Go
- `producer-go/main.go` - Go producer (single file, no framework)
- `producer-go/Dockerfile` - Multi-stage build → `scratch` image
- `consumer-go/main.go` - Go consumer
- `consumer-go/Dockerfile` - Multi-stage build → `scratch` image
- `k8s/02-producer-go.yaml` - Producer deployment (lower resource limits)
- `k8s/03-consumer-go.yaml` - Consumer deployment

### Rust
- `producer-rust/src/main.rs` - Rust producer with `rdkafka` + `tokio`
- `producer-rust/Dockerfile` - Multi-stage build → `debian-slim` image
- `consumer-rust/src/main.rs` - Rust consumer
- `consumer-rust/Dockerfile` - Multi-stage build → `debian-slim` image
- `k8s/02-producer-rust.yaml` - Producer deployment
- `k8s/03-consumer-rust.yaml` - Consumer deployment

### Shared
- `k8s/00-namespace.yaml` - Namespace for exercises
- `k8s/01-topic.yaml` - Kafka topic definition
- `test.sh` / `test.ps1` - Python-only test script
- `test-polyglot.ps1` - Multi-language build & deploy script

## Testing

```bash
# Create namespace
kubectl apply -f k8s/00-namespace.yaml

# Create topic
kubectl apply -f k8s/01-topic.yaml

# Deploy producer
kubectl apply -f k8s/02-producer.yaml

# Deploy consumer
kubectl apply -f k8s/03-consumer.yaml

# View producer logs
kubectl logs -f deployment/order-producer -n kafka-exercises

# View consumer logs
kubectl logs -f deployment/order-consumer -n kafka-exercises

# Verify topic was created
kubectl get kafkatopic orders-topic -n kafka

# Check all resources
kubectl get all -n kafka-exercises

# You should see messages being sent and received
```

## Success Criteria

- [ ] Kafka topic created successfully
- [ ] Producer sends messages every 5 seconds
- [ ] Consumer receives and logs all messages
- [ ] No errors in producer or consumer logs
- [ ] Message latency < 100ms

## Next Steps

Exercise 02: Publish-Subscribe Channel (multiple consumers)

## Questions to Consider

1. What happens if the consumer is down when messages are sent?
2. How long does Kafka retain messages by default?
3. What happens if you scale the consumer to 2 replicas?
4. How would you handle message ordering?
