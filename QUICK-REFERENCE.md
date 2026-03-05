# Quick Reference Card

Essential commands and patterns for working with Kafka on Kubernetes.

## Essential kubectl Commands

### Check Status
```powershell
# Cluster info
kubectl cluster-info

# Kafka cluster status
kubectl get kafka -n kafka

# All resources in namespace
kubectl get all -n kafka

# Pods with labels
kubectl get pods -l app=order-producer -n kafka

# Watch resources (auto-refresh)
kubectl get pods -n kafka -w
```

### Logs
```powershell
# View logs
kubectl logs deployment/order-producer -n kafka

# Follow logs (tail -f)
kubectl logs -f deployment/order-producer -n kafka

# Previous crashed pod logs
kubectl logs deployment/order-producer -n kafka --previous

# Multiple pods (all logs)
kubectl logs -l app=order-producer -n kafka
```

### Debug
```powershell
# Describe (shows events & errors)
kubectl describe pod <pod-name> -n kafka

# Shell into pod
kubectl exec -it <pod-name> -n kafka -- /bin/bash

# Run one-off command
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Port forward (access from localhost)
kubectl port-forward svc/my-service 8080:8080 -n kafka
```

### Manage Resources
```powershell
# Apply configuration
kubectl apply -f kafka-cluster.yaml

# Delete resources
kubectl delete -f kafka-cluster.yaml
kubectl delete deployment order-producer -n kafka

# Scale deployment
kubectl scale deployment order-producer --replicas=3 -n kafka

# Restart deployment
kubectl rollout restart deployment order-producer -n kafka
```

## Kafka-Specific Commands

### Topics
```powershell
# List topics (Kubernetes resource)
kubectl get kafkatopic -n kafka

# Describe topic (K8s)
kubectl describe kafkatopic orders-topic -n kafka

# List topics (directly from Kafka)
kubectl exec -it my-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe topic (detailed)
kubectl exec -it my-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh --describe --topic orders-topic --bootstrap-server localhost:9092

# Create topic (via K8s)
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

# Delete topic
kubectl delete kafkatopic orders-topic -n kafka
```

### Consumer Groups
```powershell
# List consumer groups
kubectl exec -it my-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --list --bootstrap-server localhost:9092

# Describe consumer group (shows lag!)
kubectl exec -it my-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --describe --group order-consumer-group --bootstrap-server localhost:9092

# Reset consumer group offset
kubectl exec -it my-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --reset-offsets --to-earliest --group order-consumer-group --topic orders-topic --execute --bootstrap-server localhost:9092
```

### Test with Console Producer/Consumer
```powershell
# Console producer (sends messages)
kubectl run -it kafka-producer --image=quay.io/strimzi/kafka:0.39.0-kafka-3.7.0 --rm=true --restart=Never -n kafka -- \
  bin/kafka-console-producer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic orders-topic

# Console consumer (reads messages)
kubectl run -it kafka-consumer --image=quay.io/strimzi/kafka:0.39.0-kafka-3.7.0 --rm=true --restart=Never -n kafka -- \
  bin/kafka-console-consumer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic orders-topic --from-beginning
```

## Python Kafka Code Snippets

### Producer
```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers='my-cluster-kafka-bootstrap:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',
    retries=3
)

# Send message
producer.send('orders-topic', {'orderId': '123'})

# Send with key (for partitioning)
producer.send('orders-topic', key=b'order-123', value={'orderId': '123'})

# Sync send (wait for ack)
future = producer.send('orders-topic', {'orderId': '123'})
record_metadata = future.get(timeout=10)

# Always flush and close
producer.flush()
producer.close()
```

### Consumer
```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'orders-topic',
    bootstrap_servers='my-cluster-kafka-bootstrap:9092',
    group_id='order-consumer-group',
    auto_offset_reset='earliest',  # or 'latest'
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Consume messages
for message in consumer:
    print(f"Partition: {message.partition}, Offset: {message.offset}")
    print(f"Value: {message.value}")
    
    # Process message
    process_order(message.value)

# Close when done
consumer.close()
```

### Manual Commit
```python
consumer = KafkaConsumer(
    'orders-topic',
    enable_auto_commit=False,  # Manual commit
    ...
)

for message in consumer:
    try:
        process_order(message.value)
        consumer.commit()  # Commit after successful processing
    except Exception as e:
        print(f"Error processing: {e}")
        # Don't commit - will reprocess on restart
```

## Docker Commands

### Build & Load Images

**For minikube:**
```powershell
# Set Docker environment
minikube docker-env | Invoke-Expression

# Build image
docker build -t order-producer:latest producer/

# Or load existing image
minikube image load order-producer:latest
```

**For kind:**
```powershell
# Build image
docker build -t order-producer:latest producer/

# Load into kind
kind load docker-image order-producer:latest --name kafka-learning
```

## Enterprise Integration Patterns Quick Ref

| Pattern | When to Use | Exercise |
|---------|-------------|----------|
| **Message Channel** | Basic pub/sub | 01 |
| **Publish-Subscribe** | Multiple independent consumers | 02 |
| **Point-to-Point** | Load balancing consumers | 03 |
| **Dead Letter Channel** | Handle failures | 04 |
| **Message Filter** | Selective consumption | 05 |
| **Content-Based Router** | Route by content | 06 |
| **Message Translator** | Transform formats | 07 |
| **Claim Check** | Large payloads | 08 |
| **Splitter** | Break composite messages | 09 |
| **Aggregator** | Combine messages | 10 |
| **Idempotent Consumer** | Prevent duplicates | 11 |
| **Saga** | Distributed transactions | 13 |
| **Event Sourcing** | Audit trail | 14 |
| **CQRS** | Separate read/write | 15 |

## Kafka Bootstrap Servers

| Context | Address |
|---------|---------|
| **Same namespace** | `my-cluster-kafka-bootstrap:9092` |
| **Different namespace** | `my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092` |
| **From pod** | Same as above |
| **From localhost** | Use port-forward first |

## Common Kubernetes Manifests

### Deployment
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: order-producer
  namespace: kafka
spec:
  replicas: 1
  selector:
    matchLabels:
      app: order-producer
  template:
    metadata:
      labels:
        app: order-producer
    spec:
      containers:
      - name: producer
        image: order-producer:latest
        imagePullPolicy: Never
        env:
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "my-cluster-kafka-bootstrap:9092"
        resources:
          requests:
            memory: "128Mi"
            cpu: "100m"
          limits:
            memory: "256Mi"
            cpu: "200m"
```

### Kafka Topic
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: orders-topic
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster  # REQUIRED!
spec:
  partitions: 3
  replicas: 2
  config:
    retention.ms: 604800000  # 7 days
```

## Monitoring Queries (PromQL)

```promql
# Consumer lag
sum(kafka_consumergroup_lag) by (consumergroup)

# Messages per second
rate(kafka_server_brokertopicmetrics_messagesinpersec_count[5m])

# Under-replicated partitions (should be 0)
sum(kafka_cluster_partition_under_replicated)

# Request latency P99
histogram_quantile(0.99, rate(kafka_producer_send_duration_seconds_bucket[5m]))
```

## Keyboard Shortcuts

### VS Code (for editing manifests)
- `Ctrl+Space` - Autocomplete (works with Kubernetes extension)
- `Ctrl+K Ctrl+S` - Show YAML structure
- `Ctrl+Shift+P` → "Kubernetes" - K8s commands

### Terminal
- `Ctrl+C` - Stop following logs
- `Ctrl+D` - Exit pod shell
- `Ctrl+K` - Clear screen

## When Things Break

1. **Check pods**: `kubectl get pods -n kafka`
2. **Check logs**: `kubectl logs deployment/my-app -n kafka`
3. **Check events**: `kubectl get events -n kafka --sort-by='.lastTimestamp'`
4. **Describe pod**: `kubectl describe pod <pod-name> -n kafka`
5. **Test connectivity**: `kubectl exec -it <pod> -- ping my-cluster-kafka-bootstrap`
6. **See troubleshooting guide**: [TROUBLESHOOTING.md](TROUBLESHOOTING.md)

## Resource Cleanup

```powershell
# Delete specific exercise
kubectl delete -f exercises/01-message-channel/k8s/ -n kafka

# Delete all topics
kubectl delete kafkatopic --all -n kafka

# Delete Kafka cluster (keeps operator)
kubectl delete kafka my-cluster -n kafka

# Delete everything
kubectl delete namespace kafka

# Reset minikube
minikube delete
minikube start --cpus=4 --memory=8192
```

## Print This!

**Save this file as PDF and keep it handy while working through exercises.**

File → Print → Save as PDF or use: `ctrl+p`
