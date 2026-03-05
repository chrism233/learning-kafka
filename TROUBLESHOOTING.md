# Troubleshooting Guide

Common issues and solutions when working with Kafka on Kubernetes.

## Quick Diagnostics

### Check Everything is Running
```powershell
# Check Kafka cluster status
kubectl get kafka -n kafka

# Should show: my-cluster   True

# Check all pods
kubectl get pods -n kafka

# All pods should be Running
```

### View Logs
```powershell
# Kafka broker logs
kubectl logs my-cluster-kafka-0 -n kafka

# Strimzi operator logs
kubectl logs deployment/strimzi-cluster-operator -n kafka

# Your application logs
kubectl logs deployment/order-producer -n kafka
```

## Common Issues

### 1. Kafka Cluster Won't Start

**Symptoms:**
- Pods stuck in Pending or CrashLoopBackOff
- `kubectl get kafka` shows Ready: False

**Check:**
```powershell
kubectl describe kafka my-cluster -n kafka
kubectl describe pod my-cluster-kafka-0 -n kafka
```

**Common Causes & Solutions:**

#### Insufficient Resources
```
Error: Failed to schedule pod: Insufficient CPU/memory
```
**Solution:**
```powershell
# Increase cluster resources (minikube)
minikube delete
minikube start --cpus=4 --memory=8192

# Or reduce Kafka resource requests in kafka-cluster.yaml
```

#### Storage Issues
```
Error: PersistentVolumeClaim is pending
```
**Solution:**
```powershell
# Kafka uses ephemeral storage by default
# Check if storage class exists
kubectl get storageclass

# For minikube, use:
spec:
  kafka:
    storage:
      type: ephemeral
```

### 2. Topic Creation Fails

**Symptoms:**
- `kubectl get kafkatopic` shows NotReady
- Topic not visible in Kafka

**Check:**
```powershell
kubectl describe kafkatopic orders-topic -n kafka
kubectl logs deployment/strimzi-cluster-operator -n kafka | grep -i error
```

**Common Causes & Solutions:**

#### Wrong Labels
```yaml
# Topic MUST have this label
metadata:
  labels:
    strimzi.io/cluster: my-cluster  # Match your Kafka cluster name
```

#### Cluster Not Ready
```powershell
# Verify Kafka is ready first
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=300s -n kafka
```

#### Invalid Configuration
```yaml
# Replicas can't exceed broker count
spec:
  replicas: 2  # Max 3 if you have 3 brokers
```

### 3. Producer Can't Connect to Kafka

**Symptoms:**
- Producer logs show connection errors
- Timeout errors

**Check:**
```powershell
kubectl logs deployment/order-producer -n kafka
```

**Common Errors:**

#### Wrong Bootstrap Server
```python
# ❌ Wrong (external address)
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'

# ✅ Correct (internal cluster address)
KAFKA_BOOTSTRAP_SERVERS = 'my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092'

# Or if in same namespace:
KAFKA_BOOTSTRAP_SERVERS = 'my-cluster-kafka-bootstrap:9092'
```

#### Topic Doesn't Exist
```python
# Kafka won't auto-create topics with Strimzi
# You must create KafkaTopic resource first
kubectl apply -f k8s/01-topic.yaml
```

#### Network Issues
```powershell
# Test connectivity from producer pod
kubectl exec -it deployment/order-producer -n kafka -- ping my-cluster-kafka-bootstrap

# Test Kafka port
kubectl exec -it deployment/order-producer -n kafka -- nc -zv my-cluster-kafka-bootstrap 9092
```

### 4. Consumer Not Receiving Messages

**Symptoms:**
- Producer sends messages
- Consumer doesn't log any messages

**Diagnostic Steps:**

#### 1. Verify Messages in Topic
```powershell
# Run console consumer to check messages
kubectl run kafka-consumer -ti --image=quay.io/strimzi/kafka:0.39.0-kafka-3.7.0 --rm=true --restart=Never -n kafka -- bin/kafka-console-consumer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic orders-topic --from-beginning
```

#### 2. Check Consumer Group
```powershell
# List consumer groups
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe consumer group
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

**Common Issues:**

#### Consumer Started Before Messages
```python
# Solution: Use auto_offset_reset='earliest'
consumer = KafkaConsumer(
    'orders-topic',
    auto_offset_reset='earliest',  # Read from beginning
    ...
)
```

#### Wrong Consumer Group
Multiple consumers with same group ID share messages. Check:
```python
# Each consumer should have unique group_id for pub-sub
consumer1 = KafkaConsumer(group_id='email-service')
consumer2 = KafkaConsumer(group_id='analytics-service')

# Same group_id for load balancing
consumer1 = KafkaConsumer(group_id='order-processor')
consumer2 = KafkaConsumer(group_id='order-processor')  # Shares load
```

#### Consumer Pod Not Running
```powershell
kubectl get pods -l app=order-consumer -n kafka
kubectl logs deployment/order-consumer -n kafka
```

### 5. Image Pull Errors

**Symptoms:**
```
Error: ErrImagePull or ImagePullBackOff
```

**For Local Images (minikube):**
```powershell
# Set Docker environment to minikube
minikube docker-env | Invoke-Expression

# Rebuild images
docker build -t order-producer:latest producer/

# Or load existing images
minikube image load order-producer:latest
```

**For kind:**
```powershell
# Load images into kind
kind load docker-image order-producer:latest --name kafka-learning
```

**Set imagePullPolicy:**
```yaml
spec:
  containers:
  - name: producer
    image: order-producer:latest
    imagePullPolicy: Never  # Use local image (don't pull from registry)
```

### 6. Pod Crashes / CrashLoopBackOff

**Check Logs:**
```powershell
# View current logs
kubectl logs deployment/order-producer -n kafka

# View previous crash logs
kubectl logs deployment/order-producer -n kafka --previous
```

**Common Causes:**

#### Python Import Errors
```
ModuleNotFoundError: No module named 'kafka'
```
**Solution:** Check Dockerfile has dependencies:
```dockerfile
RUN pip install kafka-python==2.0.2
```

#### Application Errors
```python
# Add error handling
try:
    producer = create_producer()
except Exception as e:
    print(f"Failed to create producer: {e}")
    time.sleep(10)  # Don't crash immediately
    raise
```

### 7. Consumer Lag Growing

**Symptoms:**
- Consumer lag increasing
- Messages piling up

**Check Lag:**
```powershell
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

Output shows:
```
LAG
1000   # Growing = problem
```

**Solutions:**

#### Scale Consumers
```powershell
# Increase replicas (up to number of partitions)
kubectl scale deployment order-consumer --replicas=3 -n kafka
```

#### Optimize Processing
```python
# Process in batches
messages = consumer.poll(timeout_ms=1000, max_records=100)
for topic_partition, records in messages.items():
    process_batch(records)  # Batch processing faster
```

#### Increase Resources
```yaml
resources:
  requests:
    cpu: "500m"     # Increase from 100m
    memory: "512Mi"  # Increase from 256Mi
```

### 8. Kubernetes Commands Fail

#### Context Issues
```powershell
# Check current context
kubectl config current-context

# Switch to minikube
kubectl config use-context minikube

# Or Docker Desktop
kubectl config use-context docker-desktop
```

#### Namespace Issues
```powershell
# Always specify namespace
kubectl get pods -n kafka

# Or set default namespace
kubectl config set-context --current --namespace=kafka
```

### 9. Monitoring Not Working

#### Prometheus Not Scraping
```powershell
# Check PodMonitor
kubectl get podmonitor -n monitoring

# Check Prometheus targets
kubectl port-forward svc/prometheus-kube-prometheus-prometheus 9090:9090 -n monitoring
# Open http://localhost:9090/targets
```

#### Grafana Can't Connect
```powershell
# Check Prometheus datasource in Grafana
# Should be: http://prometheus-kube-prometheus-prometheus:9090
```

### 10. Scripts Won't Run (Windows)

#### Bash Scripts on Windows
**Option 1: Use Git Bash**
```bash
# In Git Bash
cd exercises/01-message-channel
bash test.sh
```

**Option 2: Use WSL**
```bash
# In WSL terminal
cd /mnt/c/BitBucket/kafka/exercises/01-message-channel
bash test.sh
```

**Option 3: Convert to PowerShell**
See PowerShell versions in exercise folders

## Debug Checklist

When something doesn't work:

- [ ] Is Kubernetes cluster running? (`kubectl cluster-info`)
- [ ] Is Kafka cluster ready? (`kubectl get kafka -n kafka`)
- [ ] Are pods running? (`kubectl get pods -n kafka`)
- [ ] Does topic exist? (`kubectl get kafkatopic -n kafka`)
- [ ] Can producer connect? (Check logs)
- [ ] Are messages in topic? (Console consumer test)
- [ ] Is consumer reading? (Check logs and lag)
- [ ] Are images available locally? (For minikube/kind)
- [ ] Network connectivity? (Ping/nc from pods)
- [ ] Correct namespace? (`-n kafka`)

## Get Help Command Reference

### Kafka
```powershell
# List topics
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe topic
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders-topic

# Consumer groups
kubectl exec -it my-cluster-kafka-0 -n kafka -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Delete topic (if needed)
kubectl delete kafkatopic orders-topic -n kafka
```

### Kubernetes
```powershell
# Describe resource (shows events and errors)
kubectl describe pod <pod-name> -n kafka
kubectl describe deployment <deployment-name> -n kafka

# Events
kubectl get events -n kafka --sort-by='.lastTimestamp'

# Resource usage
kubectl top nodes
kubectl top pods -n kafka

# Shell into pod
kubectl exec -it <pod-name> -n kafka -- /bin/bash
```

## Performance Issues

### Slow Message Processing
1. **Check consumer lag** - Is it growing?
2. **Scale consumers** - Add replicas
3. **Profile code** - Where is time spent?
4. **Batch processing** - Process multiple messages together
5. **Async I/O** - Don't block on I/O operations

### High Memory Usage
1. **Check batch sizes** - Reduce if too large
2. **Process and discard** - Don't accumulate messages
3. **Set resource limits** - Prevent OOM kills
4. **Monitor metrics** - Use Prometheus/Grafana

### Network Timeouts
1. **Increase timeouts** - In producer/consumer configs
2. **Check network** - Latency between pods
3. **Tune buffer sizes** - `send.buffer.bytes`, `receive.buffer.bytes`

## Still Stuck?

1. **Read the full error message** - Don't just skim it
2. **Search GitHub issues** - Someone likely hit the same issue
3. **Check Strimzi/Kafka docs** - Official documentation
4. **Enable debug logging** - Add `--log-level=DEBUG` to apps
5. **Ask for help** - Provide: error message, logs, `kubectl describe` output

## Useful Resources

- [Strimzi Documentation](https://strimzi.io/docs/)
- [Kafka Troubleshooting Guide](https://kafka.apache.org/documentation/#troubleshooting)
- [Kubernetes Debugging](https://kubernetes.io/docs/tasks/debug/)
- [kafka-python Docs](https://kafka-python.readthedocs.io/)
