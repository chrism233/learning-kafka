# Quick Start Guide

> **📚 CKAD Students**: See [CKAD-KUBECTL-CHEATSHEET.md](CKAD-KUBECTL-CHEATSHEET.md) for imperative commands and exam strategies! Learn how to generate YAML files quickly instead of writing from scratch.

## Prerequisites Installation

### 1. Install Kubernetes (Choose One)

**Option A: Docker Desktop** (Easiest for Windows + WSL)
- Enable Kubernetes in Docker Desktop settings
- WSL2 backend recommended
- 4 CPU cores, 8GB RAM minimum

**Option B: Minikube** (More control)
```bash
# Install on WSL/Linux
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube-linux-amd64 /usr/local/bin/minikube

# Start cluster
minikube start --cpus=4 --memory=8192 --driver=docker
```

**Option C: Kind** (Kubernetes in Docker - lightweight)
```bash
# Install kind
curl -Lo ./kind https://kind.sigs.k8s.io/dl/v0.20.0/kind-linux-amd64
chmod +x ./kind
sudo mv ./kind /usr/local/bin/kind

# Create cluster
kind create cluster --name kafka-learning
```

### 2. Verify Kubernetes
```bash
kubectl cluster-info
kubectl get nodes
```

## Install Strimzi Kafka Operator

Strimzi manages Kafka on Kubernetes declaratively.

```bash
# Create namespace
kubectl create namespace kafka

# Install Strimzi operator
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka

# Wait for operator to be ready (2-3 minutes)
kubectl wait --for=condition=ready pod -l name=strimzi-cluster-operator -n kafka --timeout=300s
```

## Deploy Kafka Cluster

```bash
# Deploy Kafka cluster (from repo root)
kubectl apply -f kafka-cluster.yaml

# Wait for Kafka to be ready (takes ~2-5 minutes)
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=600s -n kafka
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=600s -n kafka

# Verify deployment
kubectl get kafka -n kafka
kubectl get pods -n kafka
```

Expected output:
```
NAME                                          READY   STATUS    RESTARTS   AGE
my-cluster-entity-operator-74b665b445-2vj7s   2/2     Running   0          30s
my-cluster-kafka-pool-0                       1/1     Running   0          78s
my-cluster-kafka-pool-1                       1/1     Running   0          78s
my-cluster-kafka-pool-2                       1/1     Running   0          78s
strimzi-cluster-operator-57bbf65d68-pltqp     1/1     Running   0          17m
```

## Understanding Your Kafka Cluster

Let's break down what each pod does - this is important for understanding how Kafka works!

### 1. Strimzi Cluster Operator
**Pod**: `strimzi-cluster-operator-*`  
**Purpose**: The "manager" that watches for Kafka resource definitions and creates/manages all the other pods.

**What it does**:
- Watches for `Kafka`, `KafkaTopic`, `KafkaUser` custom resources
- Creates and manages Kafka broker pods
- Handles upgrades and configuration changes
- Ensures your cluster matches your YAML definitions

**Think of it as**: A supervisor that reads your instructions (YAML files) and makes them happen.

---

### 2. Kafka Broker Pods (KRaft Controllers)
**Pods**: `my-cluster-kafka-pool-0`, `my-cluster-kafka-pool-1`, `my-cluster-kafka-pool-2`  
**Purpose**: The actual Kafka brokers that store and serve your messages.

**What they do**:
- **Store messages** in topics (on disk or in memory)
- **Serve consumers** who want to read messages
- **Accept messages** from producers
- **Replicate data** across brokers for fault tolerance
- **Act as controllers** (in KRaft mode) - managing cluster metadata without ZooKeeper

**Key concepts**:
- **3 brokers** = High availability (if one dies, cluster keeps running)
- **KRaft mode** = Modern Kafka (no ZooKeeper needed!)
- Each broker has an ID: 0, 1, 2
- Messages are distributed across brokers using **partitions**

**Think of them as**: Storage servers + traffic controllers for your messages.

---

### 3. Entity Operator
**Pod**: `my-cluster-entity-operator-*`  
**Container 1**: Topic Operator  
**Container 2**: User Operator

**Purpose**: Manages Kafka topics and users declaratively (the Kubernetes way).

**What the Topic Operator does**:
- Watches for `KafkaTopic` resources in Kubernetes
- Creates/updates/deletes topics in Kafka
- Keeps Kafka topics in sync with your YAML definitions
- Example: When you run `kubectl apply -f k8s/01-topic.yaml`, this operator creates the topic

**What the User Operator does**:
- Watches for `KafkaUser` resources
- Creates users and manages authentication/authorization
- Handles ACLs (Access Control Lists)

**Think of it as**: An assistant that translates Kubernetes YAML → Kafka commands.

---

## Kafka Architecture: How Messages Flow

```
┌─────────────────────────────────────────────────────────────┐
│                    Your Application                          │
│                                                              │
│  Producer (sends) ──────────┐    ┌────── Consumer (reads)   │
└─────────────────────────────┼────┼──────────────────────────┘
                              │    │
                              ▼    ▼
         ┌────────────────────────────────────────────────┐
         │         Kafka Cluster (3 brokers)              │
         │                                                 │
         │  ┌──────────┐  ┌──────────┐  ┌──────────┐     │
         │  │ Broker 0 │  │ Broker 1 │  │ Broker 2 │     │
         │  │          │  │          │  │          │     │
         │  │ Topic:   │  │ Topic:   │  │ Topic:   │     │
         │  │ orders   │  │ orders   │  │ orders   │     │
         │  │ Part 0,3 │  │ Part 1,4 │  │ Part 2,5 │     │
         │  └──────────┘  └──────────┘  └──────────┘     │
         │                                                 │
         │  Messages replicated across brokers            │
         └────────────────────────────────────────────────┘
```

### Key Kafka Concepts (You'll Learn These in the Exercises)

**Topic**: A "channel" for messages (e.g., "orders", "payments")  
**Partition**: Topics split into partitions for parallelism (like lanes on a highway)  
**Replication**: Each partition copied to multiple brokers for safety  
**Consumer Group**: Multiple consumers working together to process messages  
**Offset**: A message's position in a partition (like a bookmark)

---

## Why 3 Brokers?

- **Fault tolerance**: If 1 broker dies, you have 2 others
- **Replication factor 3**: Each message stored on 3 brokers
- **Quorum**: Needs 2 out of 3 for decisions (majority voting)
- **Production-like**: Real clusters use 3+ brokers

For learning, you *could* use 1 broker, but 3 teaches you how distributed systems work!

---

## Test Kafka Installation

```bash
# Create a test topic
kubectl apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: test-topic
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 3
  replicas: 2
EOF

# Verify topic creation
kubectl get kafkatopic -n kafka

# Test with console producer/consumer
kubectl run kafka-producer -ti --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -n kafka -- bin/kafka-console-producer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic test-topic

# In another terminal
kubectl run kafka-consumer -ti --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -n kafka -- bin/kafka-console-consumer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic test-topic --from-beginning
```

Type messages in producer terminal, they should appear in consumer terminal.

**What's happening here?**
1. You create a topic with 3 partitions
2. The Entity Operator sees the `KafkaTopic` resource and tells the brokers to create it
3. The producer sends messages to the topic
4. The consumer reads messages from the topic
5. Kafka stores messages even if no consumer is listening (unlike traditional message queues!)

## Start Exercise 01

```bash
cd exercises/01-message-channel

# Option 1: Use the automated test script (recommended)
./test.sh

# Option 2: Manual deployment
# Build images
docker build -t order-producer:latest producer/
docker build -t order-consumer:latest consumer/

# Create namespace and deploy
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-topic.yaml
kubectl apply -f k8s/02-producer.yaml
kubectl apply -f k8s/03-consumer.yaml

# Watch logs to see messages flowing
kubectl logs -f deployment/order-producer -n kafka-exercises
# In another terminal:
kubectl logs -f deployment/order-consumer -n kafka-exercises
```

**What you'll see**:
- Producer sending order events every 5 seconds
- Consumer receiving and logging each order
- Your first working Kafka pipeline! 🎉

## Common Commands

### Kafka Topics
```bash
# List topics
kubectl get kafkatopics -n kafka

# Describe topic
kubectl describe kafkatopic orders-topic -n kafka

# Delete topic
kubectl delete kafkatopic test-topic -n kafka
```

### Pods & Logs
```bash
# List all pods
kubectl get pods -n kafka

# View logs
kubectl logs <pod-name> -n kafka

# Follow logs
kubectl logs -f <pod-name> -n kafka

# Describe pod
kubectl describe pod <pod-name> -n kafka
```

### Debugging
```bash
# Shell into Kafka broker
kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- bash

# Inside pod, list topics
bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Inspect consumer groups
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Check consumer group lag
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

### Cleanup
```bash
# Delete exercise resources
kubectl delete namespace kafka-exercises

# Delete Kafka cluster (keeps operator)
kubectl delete kafka my-cluster -n kafka
kubectl delete kafkanodepool kafka-pool -n kafka

# Complete cleanup (deletes everything)
kubectl delete namespace kafka
```

## Troubleshooting

### Issue: Images not found
**Solution**: If using minikube, load local images:
```bash
minikube image load order-producer:latest
minikube image load order-consumer:latest
```

### Issue: Pods stuck in Pending
**Solution**: Check resources:
```bash
kubectl describe pod <pod-name> -n kafka
# Look for resource constraints
# Consider increasing minikube resources:
minikube delete
minikube start --cpus=4 --memory=8192
```

### Issue: Can't connect to Kafka
**Solution**: Use the correct service name:
- From same namespace: `my-cluster-kafka-bootstrap:9092`
- From other namespace: `my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092`

### Issue: Topic not created
**Solution**: Check Strimzi operator logs:
```bash
kubectl logs -f deployment/strimzi-cluster-operator -n kafka
```

### Issue: Kafka cluster won't start
**Solution**: Check if you're using the correct Kafka version:
```bash
# Check operator version
kubectl get pods -n kafka -l name=strimzi-cluster-operator -o jsonpath='{.items[0].spec.containers[0].image}'

# If operator is 0.50.x, you need Kafka 4.x
# Update kafka-cluster.yaml to use version: 4.1.1
```

## Next Steps

1. Complete Exercise 01: Message Channel
2. Complete Exercise 02: Publish-Subscribe
3. Complete Exercise 04: Dead Letter Channel
4. Continue with remaining exercises

## Useful Dashboards

### Kafka UI (Optional)
Deploy a web UI to visualize Kafka:
```bash
kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-ui
  namespace: kafka
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka-ui
  template:
    metadata:
      labels:
        app: kafka-ui
    spec:
      containers:
      - name: kafka-ui
        image: provectuslabs/kafka-ui:latest
        ports:
        - containerPort: 8080
        env:
        - name: KAFKA_CLUSTERS_0_NAME
          value: "my-cluster"
        - name: KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS
          value: "my-cluster-kafka-bootstrap:9092"
---
apiVersion: v1
kind: Service
metadata:
  name: kafka-ui
  namespace: kafka
spec:
  type: NodePort
  selector:
    app: kafka-ui
  ports:
  - port: 8080
    targetPort: 8080
    nodePort: 30080
EOF

# Access at http://localhost:30080 (or $(minikube ip):30080 if using minikube)
```

**What the UI shows**:
- All topics and their configurations
- Messages in topics (live view)
- Consumer groups and their lag
- Broker health and configuration
- Schema registry (if configured)

## Resources

- [Strimzi Documentation](https://strimzi.io/docs/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kubernetes Basics](https://kubernetes.io/docs/tutorials/kubernetes-basics/)
