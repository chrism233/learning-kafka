# Kafka + Kubernetes: Enterprise Integration Patterns

A practical exercise series implementing Enterprise Integration Patterns with Kafka, deployed on Kubernetes.

## 🚀 Quick Start

1. **Setup**: Follow [SETUP.md](SETUP.md) to install Kubernetes and Kafka
2. **CKAD Prep**: See [CKAD-KUBECTL-CHEATSHEET.md](CKAD-KUBECTL-CHEATSHEET.md) for kubectl imperative commands
3. **Learn**: Start with [Exercise 01](exercises/01-message-channel/README.md)

## Prerequisites
- Kubernetes cluster (minikube, kind, or Docker Desktop)
- kubectl configured
- Docker for building images
- Basic understanding of Kafka concepts

## Exercise Structure

Each exercise builds on Enterprise Integration Patterns and includes:
- Pattern explanation
- Kafka implementation
- Kubernetes deployment manifests
- Testing instructions
- Real-world use cases

## Series Overview

### Phase 1: Foundational Patterns (Kafka Core)
1. **Message Channel** - Basic producer/consumer
2. **Publish-Subscribe Channel** - Multiple consumers, single topic
3. **Point-to-Point Channel** - Consumer groups
4. **Dead Letter Channel** - Error handling with DLQ

### Phase 2: Message Processing Patterns
5. **Message Filter** - Filter events based on criteria
6. **Content-Based Router** - Route messages to different topics
7. **Message Translator** - Transform message formats
8. **Claim Check** - Store large payloads externally (Redis/S3)

### Phase 3: Advanced Patterns
9. **Splitter** - Split composite messages
10. **Aggregator** - Combine multiple messages
11. **Idempotent Consumer** - Exactly-once processing
12. **Competing Consumers** - Parallel processing with consumer groups

### Phase 4: Complex Patterns
13. **Saga Pattern** - Distributed transactions
14. **Event Sourcing** - Store events as source of truth
15. **CQRS** - Separate read/write models
16. **Scatter-Gather** - Query multiple services, aggregate results

### Phase 5: Production Patterns
17. **Circuit Breaker** - Fault tolerance with Kafka Streams
18. **Retry with Backoff** - Resilient message processing
19. **Monitoring & Observability** - Prometheus + Grafana
20. **Multi-tenant Kafka** - Namespaces and resource quotas

## Technology Stack

- **Kafka** - Message broker
- **Kubernetes** - Orchestration
- **Redis** - Caching & claim check storage
- **PostgreSQL** - Event store for CQRS/Event Sourcing
- **Prometheus + Grafana** - Monitoring
- **Strimzi** - Kafka operator for Kubernetes

## Getting Started

Start with Exercise 01 and work sequentially. Each exercise includes:
```
exercises/
  01-message-channel/
    README.md           # Pattern explanation & instructions
    producer/           # Application code
    consumer/           # Application code
    k8s/                # Kubernetes manifests
    test.sh             # Testing script
```

## Quick Setup

```bash
# Install Strimzi Kafka operator
kubectl create namespace kafka
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka

# Deploy Kafka cluster
kubectl apply -f kafka-cluster.yaml -n kafka

# Wait for Kafka to be ready
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=300s -n kafka
```

## Learning Path

1. Complete exercises 1-4 (Foundational)
2. Build a simple e-commerce order processing system
3. Complete exercises 5-8 (Message Processing)
4. Enhance the order system with routing and transformation
5. Complete exercises 9-12 (Advanced)
6. Complete exercises 13-16 (Complex)
7. Build a complete microservices system
8. Complete exercises 17-20 (Production)

## Resources

- [Enterprise Integration Patterns Book](https://www.enterpriseintegrationpatterns.com/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Strimzi Documentation](https://strimzi.io/docs/)

## CKAD Exam Preparation

This repository includes exercises that help with CKAD certification:

- **[CKAD-KUBECTL-CHEATSHEET.md](CKAD-KUBECTL-CHEATSHEET.md)** - Complete guide to imperative kubectl commands
- **Each exercise README** - Shows both declarative (YAML) and imperative (kubectl commands) approaches
- **Practice deployments** - All exercises use real Kubernetes resources

**CKAD-relevant skills you'll learn**:
- Creating Deployments, Services, ConfigMaps, Secrets imperatively
- Managing multi-container pods (sidecars, init containers)
- Resource limits and requests
- Environment variables and volume mounts
- Debugging with kubectl logs, exec, describe
- Network policies and service discovery
- Jobs and CronJobs for batch processing

**Exam tip**: Use `kubectl create --dry-run=client -o yaml` to generate templates, then edit quickly. See the cheatsheet for examples!
