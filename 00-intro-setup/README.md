# Module 00: Introduction to Kafka and Environment Setup

**Duration**: ~45 minutes  
**Goal**: Understand what Kafka is, why we need it, and get your development environment running

---

## What You'll Learn

- What is Apache Kafka and why do companies use it?
- Key Kafka concepts: Topics, Brokers, Producers, Consumers
- The difference between traditional messaging and Kafka
- How Kubernetes makes Kafka deployment easier
- Set up your complete learning environment

---

## Prerequisites

- **Computer**: Windows with WSL2, Mac, or Linux
- **Time**: 45 minutes
- **Existing knowledge**: 
  - Basic command line usage
  - What Docker containers are (high-level)
  - Optional: Basic understanding of message queues

**No prior Kafka or Kubernetes experience needed!**

---

## Lesson 1: What is Kafka? (10 minutes)

### The Problem Kafka Solves

Imagine you're building an e-commerce website:

**Without Kafka**:
```
Order Service → [HTTP call] → Payment Service
              → [HTTP call] → Inventory Service  
              → [HTTP call] → Email Service
              → [HTTP call] → Analytics Service
```

**Problems**:
- What if Payment Service is down? Order fails! ❌
- What if Email Service is slow? User waits! ⏰
- What if we add a new Notification Service? Change Order Service code! 🔧
- Order Service must know about ALL services! 🤯

**With Kafka**:
```
Order Service → [publish event] → Kafka Topic: "orders"
                                       ↓
                    ┌──────────────────┼──────────────────┐
                    ↓                  ↓                  ↓
            Payment Service    Inventory Service    Email Service
                    ↓                  ↓                  ↓
            Analytics Service   Notification Service   ...
```

**Benefits**:
- Services are independent (decoupled) ✅
- Services can be down temporarily - events wait in Kafka ✅
- Add new services without changing existing code ✅
- Order Service doesn't need to know about consumers ✅

---

### What is Kafka?

**Apache Kafka** is a **distributed event streaming platform**.

Think of it as:
- A super-fast, reliable **message broker** (like RabbitMQ, but different)
- A **database for events** that keeps messages for days/weeks/forever
- A **buffer between services** that handles millions of messages per second

**Key Characteristics**:
- **Fast**: Millions of messages per second
- **Durable**: Messages stored on disk, not lost if service crashes
- **Scalable**: Add more servers as you grow
- **Distributed**: No single point of failure

**Real-World Users**:
- LinkedIn (where it was created) - 7+ trillion messages/day
- Netflix - Processes 700+ billion events/day
- Uber - Real-time trip tracking
- Airbnb - Booking and availability updates

---

### Key Kafka Concepts

#### 1. **Topic** - A Category of Messages
Think of a topic as a "channel" or "category":
- `orders` - All order-related events
- `payments` - Payment transactions
- `user-activity` - User clicks, views, searches

```
Topic: orders
├── Order Created
├── Order Paid
├── Order Shipped
└── Order Delivered
```

#### 2. **Producer** - Sends Messages
Any application that writes events to Kafka:
```python
# Producer code
producer.send('orders', {
    'orderId': '12345',
    'amount': 99.99,
    'status': 'created'
})
```

#### 3. **Consumer** - Reads Messages
Any application that reads events from Kafka:
```python
# Consumer code
for message in consumer:
    order = message.value
    print(f"Processing order {order['orderId']}")
```

#### 4. **Broker** - Kafka Server
A Kafka server that stores messages:
- You typically run 3+ brokers for reliability
- If one broker dies, others keep working

#### 5. **Partition** - Parallel Processing
Topics are split into partitions for parallelism:
```
Topic: orders (6 partitions)
├── Partition 0: [msg1, msg4, msg7, ...]
├── Partition 1: [msg2, msg5, msg8, ...]
├── Partition 2: [msg3, msg6, msg9, ...]
├── Partition 3: [msg10, msg13, ...]
├── Partition 4: [msg11, msg14, ...]
└── Partition 5: [msg12, msg15, ...]
```

**Why partitions?**
- Multiple consumers can read in parallel (faster!)
- Each partition maintains order
- More partitions = more parallelism

#### 6. **Consumer Group** - Load Balancing
Multiple consumers working together:
```
Consumer Group: order-processors
├── Consumer 1 → reads Partitions 0, 1
├── Consumer 2 → reads Partitions 2, 3
└── Consumer 3 → reads Partitions 4, 5
```

Each consumer in a group reads from different partitions = automatic load balancing!

---

### Kafka vs Traditional Message Queues

| Feature | Traditional Queue (RabbitMQ, SQS) | Kafka |
|---------|-----------------------------------|-------|
| **Message retention** | Deleted after consumption | Kept for days/weeks/forever |
| **Consumers** | Each message to ONE consumer | MANY consumers can read same message |
| **Replay** | Can't re-read old messages | Can rewind and replay! |
| **Speed** | Thousands/sec | Millions/sec |
| **Use case** | Work queues, task distribution | Event streaming, analytics, logs |

**Example**:
```
RabbitMQ:
  Producer → Queue → Consumer 1 (message deleted)
                   ✗ Consumer 2 (can't read it)

Kafka:
  Producer → Topic → Consumer 1 (reads message)
                   → Consumer 2 (also reads message)
                   → Consumer 3 (also reads message)
                   → Consumer 4 (joins tomorrow, reads old messages!)
```

---

## Lesson 2: Why Kubernetes for Kafka? (5 minutes)

### Running Kafka Traditionally

**Manual setup** (old way):
```bash
# Download Kafka
wget kafka-3.7.0.tgz
tar -xzf kafka-3.7.0.tgz

# Configure broker 1
vim config/server1.properties
# Configure broker 2
vim config/server2.properties
# Configure broker 3
vim config/server3.properties

# Start ZooKeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start 3 Kafka brokers manually
bin/kafka-server-start.sh config/server1.properties
bin/kafka-server-start.sh config/server2.properties
bin/kafka-server-start.sh config/server3.properties
```

**Problems**:
- Manual configuration ❌
- No automatic restart if broker crashes ❌
- Hard to scale (add more brokers) ❌
- Monitoring is manual ❌

### Kubernetes + Strimzi (Modern Way)

**With Kubernetes + Strimzi**:
```bash
# Install operator
kubectl create -f strimzi-operator.yaml

# Deploy 3-broker cluster
kubectl apply -f kafka-cluster.yaml

# Done! Kubernetes handles:
# ✅ Starting brokers
# ✅ Restarting if they crash
# ✅ Health checks
# ✅ Scaling up/down
# ✅ Rolling updates
```

**Benefits**:
- **Declarative**: Describe what you want, K8s makes it happen
- **Self-healing**: Broker dies? K8s restarts it automatically
- **Scalable**: Change `replicas: 3` → `replicas: 5`, apply, done!
- **GitOps-ready**: Your infrastructure is version-controlled code

---

## Lesson 3: Course Technology Stack (5 minutes)

### What We'll Use

1. **Apache Kafka 4.1.1** - The latest version (KRaft mode, no ZooKeeper!)
2. **Kubernetes** - Container orchestration
3. **Strimzi 0.50** - Kafka operator for Kubernetes
4. **Docker** - For building our applications
5. **Python** - For producers and consumers (simple to learn)
6. **Languages for complete project**: Python, Go, Java, Node.js (polyglot microservices!)

### Course Structure Preview

```
Module 00: Introduction & Setup (You are here!)
Module 01: First Kafka Messages
Module 02: Publish-Subscribe Pattern
Module 03: Error Handling (Dead Letter Queues)
Module 04: Message Routing & Transformation
Module 05: Advanced Patterns
Module 06: Complete Microservices Project
Module 07: Production Best Practices & CKAD Prep
```

---

## Lesson 4: Environment Setup (15 minutes)

### What We're Installing

1. **WSL2** (Windows users only) - Linux environment on Windows
2. **Docker** - Container runtime
3. **Kubernetes** - Via Docker Desktop, Minikube, or Kind
4. **kubectl** - Kubernetes CLI
5. **Strimzi** - Kafka operator
6. **Kafka Cluster** - 3 brokers running in Kubernetes

### Installation Steps

#### Step 1: Install Prerequisites

**Windows (WSL2):**
```bash
# Install WSL2 (PowerShell as Admin)
wsl --install

# Install Docker Desktop
# Download from https://www.docker.com/products/docker-desktop/
# Enable Kubernetes in Docker Desktop settings
```

**Mac:**
```bash
# Install Docker Desktop
# Download from https://www.docker.com/products/docker-desktop/
# Enable Kubernetes in Docker Desktop settings

# Or use Homebrew
brew install --cask docker
```

**Linux:**
```bash
# Install Docker
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh

# Install Minikube
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube-linux-amd64 /usr/local/bin/minikube

# Start Kubernetes
minikube start --cpus=4 --memory=8192 --driver=docker
```

#### Step 2: Verify Installation

```bash
# Check Docker
docker --version
docker ps

# Check Kubernetes
kubectl version --client
kubectl cluster-info
kubectl get nodes

# You should see one node in "Ready" state
```

**Expected output**:
```
NAME                 STATUS   ROLES           AGE   VERSION
docker-desktop       Ready    control-plane   5m    v1.28.2
```

---

## Lesson 5: Building the Kafka Cluster YAML (10 minutes)

### Understanding Custom Resource Definitions (CRDs)

First, let's understand **CRDs**:

```bash
# Standard Kubernetes resources (built-in):
kubectl create deployment web --image=nginx  # ✅ Works!

# Custom resources (added by operators):
kubectl create kafka my-cluster  # ❌ Won't work - not a standard resource!
```

**Kafka is a CRD** (Custom Resource Definition) added by Strimzi.

**How to create CRD YAML**:
1. ❌ Can't use `kubectl create --dry-run`
2. ✅ Use `kubectl explain kafka`
3. ✅ Copy from Strimzi examples
4. ✅ Start minimal, build incrementally

### Step-by-Step: Building kafka-cluster.yaml

#### Step 1: Explore What's Possible

```bash
# After installing Strimzi, you can explore the CRD:
kubectl explain kafka
kubectl explain kafka.spec
kubectl explain kafka.spec.kafka
```

**Output shows all available fields:**
```
KIND:     Kafka
VERSION:  kafka.strimzi.io/v1

DESCRIPTION:
     Kafka resource definition

FIELDS:
   spec  <Object>
     Specification of the Kafka cluster
```

#### Step 2: Start with Minimal YAML

Create `kafka-cluster.yaml`:

```yaml
---
# First: Define a pool of Kafka brokers (KRaft mode - no ZooKeeper!)
apiVersion: kafka.strimzi.io/v1
kind: KafkaNodePool
metadata:
  name: kafka-pool
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster  # Must match Kafka resource name
spec:
  replicas: 1  # Start with 1 broker (we'll increase this)
  roles:
    - broker      # Handles client connections
    - controller  # Manages cluster metadata (replaces ZooKeeper)
  storage:
    type: ephemeral  # Data deleted on pod restart (OK for learning)

---
# Second: Define the Kafka cluster configuration
apiVersion: kafka.strimzi.io/v1
kind: Kafka
metadata:
  name: my-cluster
  namespace: kafka
  annotations:
    strimzi.io/kraft: enabled        # Use KRaft mode
    strimzi.io/node-pools: enabled   # Use node pools
spec:
  kafka:
    version: 4.1.1            # Kafka version
    metadataVersion: "4.1"    # Must be a string!
    listeners:                # How clients connect
      - name: plain           # Listener name
        port: 9092            # Port number
        type: internal        # Only accessible within K8s cluster
        tls: false            # No encryption (for learning)
  entityOperator:             # Manages topics and users
    topicOperator: {}         # Empty = default settings
    userOperator: {}
```

**Key decisions explained**:
- `replicas: 1` - Start small, increase later
- `storage: ephemeral` - Fast to start, data not persistent (learning mode)
- `tls: false` - No encryption (simpler for learning)
- `internal` - Not exposed outside K8s (security)

#### Step 3: Test the Minimal Cluster

```bash
# Apply it
kubectl apply -f kafka-cluster.yaml

# Watch it start (takes 2-3 minutes)
kubectl get pods -n kafka -w

# Wait for Ready
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=300s -n kafka
```

#### Step 4: Increase to Production-Like Setup

Now update the YAML to be more realistic:

```yaml
spec:
  replicas: 3  # Change from 1 to 3 brokers
```

Add Kafka configuration:
```yaml
spec:
  kafka:
    version: 4.1.1
    metadataVersion: "4.1"
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
      - name: tls          # Add TLS listener
        port: 9093
        type: internal
        tls: true
    config:                # Add broker config
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      default.replication.factor: 3
      min.insync.replicas: 2
```

**What this config does**:
- `replication.factor: 3` - Each message stored on 3 brokers (redundancy!)
- `min.insync.replicas: 2` - At least 2 brokers must acknowledge writes
- If 1 broker dies, cluster keeps working! ✅

#### Step 5: Apply and Verify

```bash
# Apply updated config
kubectl apply -f kafka-cluster.yaml

# Watch rolling update (Strimzi updates one broker at a time)
kubectl get pods -n kafka -w

# Should see 3 Kafka brokers:
# my-cluster-kafka-pool-0
# my-cluster-kafka-pool-1
# my-cluster-kafka-pool-2
```

---

## Lesson 6: Install Strimzi and Deploy Kafka (10 minutes)

### What is Strimzi?

**Strimzi** is a Kubernetes operator that makes running Kafka on Kubernetes easy.

**Without Strimzi**: Manually create Deployments, Services, ConfigMaps, StatefulSets...
**With Strimzi**: Write simple YAML like `kafka-cluster.yaml`, Strimzi does the rest!

### Installation Steps

#### Step 1: Create Namespace

```bash
# Create namespace for Kafka infrastructure
kubectl create namespace kafka

# Verify
kubectl get namespaces
```

**Why a namespace?**
- Isolates Kafka resources
- Makes cleanup easier (`kubectl delete namespace kafka`)
- Follows Kubernetes best practices

#### Step 2: Install Strimzi Operator

```bash
# Install the latest Strimzi operator
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka

# This installs:
# - Custom Resource Definitions (Kafka, KafkaTopic, KafkaUser)
# - RBAC rules
# - Strimzi Cluster Operator deployment
```

**Wait for operator to be ready**:
```bash
kubectl wait --for=condition=ready pod -l name=strimzi-cluster-operator -n kafka --timeout=300s

# Check it's running
kubectl get pods -n kafka
```

**Expected output**:
```
NAME                                        READY   STATUS    RESTARTS   AGE
strimzi-cluster-operator-57bbf65d68-pltqp   1/1     Running   0          2m
```

#### Step 3: Deploy Kafka Cluster

```bash
# Apply the kafka-cluster.yaml we built
kubectl apply -f kafka-cluster.yaml

# This creates:
# - KafkaNodePool resource
# - Kafka resource
# 
# Strimzi sees these and creates:
# - StatefulSet for Kafka brokers
# - Services for internal/external access
# - ConfigMaps for configuration
# - Secrets for TLS certificates
```

**Watch the magic happen**:
```bash
# Watch pods starting
kubectl get pods -n kafka -w

# You'll see (in order):
# 1. my-cluster-kafka-pool-0        (first broker)
# 2. my-cluster-kafka-pool-1        (second broker)
# 3. my-cluster-kafka-pool-2        (third broker)
# 4. my-cluster-entity-operator-*   (topic/user operator)
```

**Wait for cluster to be ready** (2-5 minutes):
```bash
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=600s -n kafka
```

#### Step 4: Verify Installation

```bash
# Check Kafka resource status
kubectl get kafka -n kafka

# Should show:
# NAME         READY
# my-cluster   True

# Check all pods
kubectl get pods -n kafka

# Should show:
NAME                                          READY   STATUS    RESTARTS   AGE
my-cluster-entity-operator-74b665b445-2vj7s   2/2     Running   0          1m
my-cluster-kafka-pool-0                       1/1     Running   0          3m
my-cluster-kafka-pool-1                       1/1     Running   0          3m
my-cluster-kafka-pool-2                       1/1     Running   0          3m
strimzi-cluster-operator-57bbf65d68-pltqp     1/1     Running   0          5m
```

**What each pod does**:
- `strimzi-cluster-operator` - Watches for Kafka resources, creates/manages pods
- `my-cluster-kafka-pool-*` - Kafka broker pods (3 for high availability)
- `my-cluster-entity-operator` - Manages topics and users

---

## Lesson 7: Your First Kafka Message (5 minutes)

### Test with Console Producer/Consumer

#### Create a Test Topic

```bash
# Create a topic using Strimzi
kubectl apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: hello-world
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 3
  replicas: 2
  config:
    retention.ms: 3600000  # Keep messages for 1 hour
EOF

# Verify topic created
kubectl get kafkatopic -n kafka
```

#### Start a Consumer

```bash
# Open a terminal and run consumer
kubectl -n kafka run kafka-consumer -ti \
  --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 \
  --rm=true --restart=Never -- \
  bin/kafka-console-consumer.sh \
    --bootstrap-server my-cluster-kafka-bootstrap:9092 \
    --topic hello-world \
    --from-beginning

# This will wait for messages...
```

#### Send Messages from Producer

```bash
# Open ANOTHER terminal and run producer
kubectl -n kafka run kafka-producer -ti \
  --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 \
  --rm=true --restart=Never -- \
  bin/kafka-console-producer.sh \
    --bootstrap-server my-cluster-kafka-bootstrap:9092 \
    --topic hello-world

# You'll see a prompt:
# >

# Type messages and press Enter:
> Hello Kafka!
> My first message
> This is amazing!
```

**In the consumer terminal, you'll see**:
```
Hello Kafka!
My first message
This is amazing!
```

**Congratulations!** 🎉 You just:
1. ✅ Installed Kubernetes
2. ✅ Deployed Strimzi Kafka operator
3. ✅ Created a 3-broker Kafka cluster
4. ✅ Created a topic
5. ✅ Sent and received your first Kafka messages!

---

## Module Summary

### What You Learned

✅ **Kafka fundamentals**: Topics, Brokers, Producers, Consumers, Partitions  
✅ **Why Kafka**: Event streaming vs traditional message queues  
✅ **Kubernetes benefits**: Declarative, self-healing, scalable  
✅ **Strimzi operator**: Simplifies Kafka on Kubernetes  
✅ **Hands-on**: Built kafka-cluster.yaml from scratch  
✅ **Running cluster**: 3-broker Kafka cluster in Kubernetes  
✅ **First messages**: Producer → Kafka → Consumer workflow  

### Key Takeaways

1. **Kafka = Event Streaming Platform**
   - Stores messages for replay
   - Multiple consumers can read same messages
   - Millions of messages per second

2. **Kubernetes + Strimzi = Easy Kafka**
   - Declarative configuration (YAML)
   - Automatic scaling and healing
   - Production-ready in minutes

3. **Building CRD YAML**
   - Can't use `kubectl create --dry-run`
   - Use `kubectl explain` to explore fields
   - Start minimal, add features incrementally

### Next Module Preview

**Module 01: Message Channel Pattern**
- Build a real producer application (Python)
- Build a real consumer application (Python)
- Deploy to Kubernetes
- Implement proper error handling
- Monitor message flow

See you in Module 01! 🚀

---

## Troubleshooting

### Issue: Pods stuck in Pending

```bash
# Check why
kubectl describe pod my-cluster-kafka-pool-0 -n kafka

# Common cause: Not enough resources
# Solution: Increase Docker Desktop memory to 8GB
```

### Issue: Kafka not Ready after 10 minutes

```bash
# Check operator logs
kubectl logs -n kafka deployment/strimzi-cluster-operator --tail=100

# Common cause: Wrong Kafka version
# Solution: Check supported versions in operator logs
```

### Issue: Can't connect to Kafka

```bash
# Check service
kubectl get svc -n kafka

# Service name: my-cluster-kafka-bootstrap
# Port: 9092
# Connection string: my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092
```

### Issue: Topic not created

```bash
# Check entity operator logs
kubectl logs -n kafka deployment/my-cluster-entity-operator -c topic-operator

# Verify topic resource
kubectl describe kafkatopic hello-world -n kafka
```

---

## Additional Resources

- [Strimzi Documentation](https://strimzi.io/docs/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kubernetes Basics Tutorial](https://kubernetes.io/docs/tutorials/kubernetes-basics/)
- [Course GitHub Repository](https://github.com/yourusername/kafka-kubernetes-course)

---

## Quiz

Test your understanding:

1. What are the 3 main components of a Kafka message flow?
2. What's the difference between Kafka and traditional message queues?
3. What does the KafkaNodePool resource define?
4. What command verifies your Kafka cluster is ready?
5. How do you explore available fields for a Kafka CRD?

**Answers in next module!**
