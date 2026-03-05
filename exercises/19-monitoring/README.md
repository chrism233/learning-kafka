# Exercise 19: Monitoring & Observability

## Pattern: Monitoring & Observability for Kafka on Kubernetes

**Problem**: How do you monitor Kafka performance, detect issues, and troubleshoot problems in production?

**Solution**: Implement comprehensive monitoring with Prometheus for metrics, Grafana for visualization, and proper logging/tracing for observability.

## Learning Objectives

- Deploy Prometheus & Grafana on Kubernetes
- Configure Strimzi Kafka metrics export
- Monitor Kafka broker, topic, and consumer metrics
- Set up alerts for common issues
- Understand key Kafka performance indicators
- Implement distributed tracing

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Grafana Dashboard                        │
│  - Throughput, Latency, Consumer Lag, Errors                │
└────────────────────┬────────────────────────────────────────┘
                     │ Query
                     ▼
┌─────────────────────────────────────────────────────────────┐
│                      Prometheus                              │
│  - Scrapes metrics every 15s                                 │
│  - Stores time-series data                                   │
│  - Evaluates alert rules                                     │
└──┬──────────────┬──────────────┬──────────────┬─────────────┘
   │              │              │              │
   │ Scrape       │ Scrape       │ Scrape       │ Scrape
   ▼              ▼              ▼              ▼
┌──────┐    ┌──────────┐   ┌──────────┐   ┌──────────┐
│Kafka │    │ Producer │   │ Consumer │   │ Exporter │
│Broker│    │   App    │   │   App    │   │   Pods   │
└──────┘    └──────────┘   └──────────┘   └──────────┘
```

## Key Metrics to Monitor

### Broker Metrics
- **CPU & Memory Usage**: Resource utilization
- **Network I/O**: Bytes in/out per second
- **Request Rate**: Produce/Fetch requests per second
- **Request Latency**: p50, p95, p99 request times
- **Active Controller**: Exactly one broker should be controller

### Topic Metrics
- **Under-Replicated Partitions**: Should be 0
- **Offline Partitions**: Should be 0
- **Log Size**: Disk space used per topic
- **Messages In Rate**: Messages received per second

### Producer Metrics
- **Send Rate**: Messages sent per second
- **Send Latency**: Time to send message
- **Error Rate**: Failed sends
- **Batch Size**: Average batch size
- **Record Queue Time**: Time in send buffer

### Consumer Metrics
- **Lag**: Messages behind (critical!)
- **Fetch Rate**: Messages consumed per second
- **Fetch Latency**: Time to fetch messages
- **Commit Rate**: Offset commit frequency
- **Rebalance Rate**: Consumer group rebalances

## Critical Alerts

### 1. Consumer Lag Alert
```yaml
alert: ConsumerLagHigh
expr: kafka_consumergroup_lag > 1000
for: 5m
severity: warning
annotations:
  description: "Consumer group {{ $labels.group }} is {{ $value }} messages behind"
```

### 2. Under-Replicated Partitions
```yaml
alert: UnderReplicatedPartitions
expr: kafka_cluster_partition_under_replicated > 0
for: 5m
severity: critical
annotations:
  description: "{{ $value }} under-replicated partitions detected"
```

### 3. Offline Partitions
```yaml
alert: OfflinePartitions
expr: kafka_controller_offline_partitions_count > 0
for: 1m
severity: critical
annotations:
  description: "{{ $value }} offline partitions detected"
```

### 4. Broker Down
```yaml
alert: KafkaBrokerDown
expr: kafka_brokers < 3
for: 2m
severity: critical
annotations:
  description: "Only {{ $value }} of 3 Kafka brokers are available"
```

## Implementation Tasks

### 1. Deploy Prometheus Stack

Using kube-prometheus-stack Helm chart:
```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install prometheus prometheus-community/kube-prometheus-stack -n monitoring --create-namespace
```

### 2. Configure Kafka Metrics Export

Update `kafka-cluster.yaml` to enable metrics:
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: my-cluster
spec:
  kafka:
    metricsConfig:
      type: jmxPrometheusExporter
      valueFrom:
        configMapKeyRef:
          name: kafka-metrics
          key: kafka-metrics-config.yml
```

### 3. Deploy PodMonitor

Tell Prometheus to scrape Kafka metrics:
```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: kafka-metrics
spec:
  selector:
    matchLabels:
      strimzi.io/cluster: my-cluster
  podMetricsEndpoints:
  - port: tcp-prometheus
    interval: 15s
```

### 4. Import Grafana Dashboards

Strimzi provides pre-built Grafana dashboards:
- Kafka Overview
- Kafka Broker
- Kafka Topics
- Kafka Consumer Groups
- ZooKeeper

### 5. Instrument Applications

Add Prometheus client to producer/consumer:
```python
from prometheus_client import Counter, Histogram, start_http_server

messages_sent = Counter('kafka_producer_messages_sent_total', 'Total messages sent')
send_duration = Histogram('kafka_producer_send_duration_seconds', 'Message send duration')

# In your code:
with send_duration.time():
    producer.send(topic, message)
messages_sent.inc()
```

## Files

- `k8s/01-prometheus-stack.yaml` - Prometheus & Grafana
- `k8s/02-kafka-metrics-config.yaml` - JMX exporter config
- `k8s/03-podmonitor.yaml` - Scrape configuration
- `k8s/04-alerts.yaml` - Alert rules
- `dashboards/` - Grafana dashboard JSONs
- `producer/app.py` - Instrumented producer
- `consumer/app.py` - Instrumented consumer
- `test.sh` - Deploy and test

## Grafana Dashboards

### Kafka Overview Dashboard
- Cluster health status
- Total throughput (MB/s)
- Active connections
- Request rate

### Consumer Lag Dashboard
- Lag per consumer group
- Lag trend over time
- Messages consumed/sec
- Time to drain lag

### Broker Performance Dashboard
- CPU, Memory, Disk usage per broker
- Network I/O
- Request latency percentiles
- Under-replicated partitions

## Testing

```bash
# Deploy monitoring stack
bash test.sh

# Access Grafana
kubectl port-forward svc/prometheus-grafana 3000:80 -n monitoring
# Open http://localhost:3000
# Username: admin, Password: prom-operator

# Access Prometheus
kubectl port-forward svc/prometheus-kube-prometheus-prometheus 9090:9090 -n monitoring
# Open http://localhost:9090

# Generate load
kubectl apply -f load-generator.yaml

# Watch metrics in Grafana
```

## Key Queries (PromQL)

### Consumer Lag
```promql
sum(kafka_consumergroup_lag) by (consumergroup)
```

### Messages Per Second
```promql
rate(kafka_server_brokertopicmetrics_messagesinpersec_count[5m])
```

### Producer Success Rate
```promql
rate(kafka_producer_messages_sent_total[5m]) 
/ 
(rate(kafka_producer_messages_sent_total[5m]) + rate(kafka_producer_errors_total[5m]))
```

### P99 Request Latency
```promql
histogram_quantile(0.99, rate(kafka_producer_send_duration_seconds_bucket[5m]))
```

### Under-Replicated Partitions
```promql
sum(kafka_cluster_partition_under_replicated)
```

## Distributed Tracing (Advanced)

Add OpenTelemetry for distributed tracing:

```python
from opentelemetry import trace
from opentelemetry.instrumentation.kafka import KafkaInstrumentor

tracer = trace.get_tracer(__name__)
KafkaInstrumentor().instrument()

with tracer.start_as_current_span("process-order"):
    producer.send(topic, message)
```

Traces show:
- Producer → Kafka → Consumer flow
- End-to-end latency
- Where time is spent
- Error propagation

## Log Aggregation

Deploy EFK stack (Elasticsearch, Fluentd, Kibana):
```bash
# Fluentd collects logs from all pods
# Stores in Elasticsearch
# Visualize in Kibana
```

Search logs:
- All ERROR logs in last hour
- Producer connection errors
- Consumer rebalance events
- Slow queries (>1s)

## Real-World Scenarios

### Scenario 1: Slow Consumer
**Symptoms**: Consumer lag increasing
**Diagnosis**:
1. Check consumer lag metric
2. Check consumer fetch rate (should be high)
3. Check consumer processing time
**Solution**: Scale consumer replicas or optimize processing

### Scenario 2: Broker Overload
**Symptoms**: High broker CPU, increased latency
**Diagnosis**:
1. Check broker CPU/memory
2. Check request queue size
3. Check network I/O
**Solution**: Add brokers or increase resources

### Scenario 3: Topic Hotspot
**Symptoms**: One partition much larger than others
**Diagnosis**:
1. Check partition sizes
2. Check key distribution
**Solution**: Fix partitioning key or increase partitions

## Success Criteria

- [ ] Prometheus scraping Kafka metrics
- [ ] Grafana dashboards displaying data
- [ ] Alerts configured and firing for test scenarios
- [ ] Producer/consumer metrics visible
- [ ] Consumer lag tracked accurately
- [ ] Log aggregation working

## Best Practices

1. **Alert on Symptoms**: User-facing issues (lag), not just resource usage
2. **Set Appropriate Thresholds**: Based on your SLAs
3. **Reduce Alert Fatigue**: Don't alert on every minor issue
4. **Dashboard Hierarchy**: Overview → Drill-down → Debug
5. **Retention**: Keep metrics for 30+ days for trend analysis
6. **Document Runbooks**: What to do when alerts fire

## Monitoring Checklist

- [ ] Broker health (CPU, memory, disk, network)
- [ ] Replication status (under-replicated partitions)
- [ ] Consumer lag per group
- [ ] Producer error rate
- [ ] Request latency (p50, p95, p99)
- [ ] Disk usage and growth rate
- [ ] JVM heap usage
- [ ] Network errors
- [ ] Log errors

## Next Steps

Exercise 20: Multi-tenant Kafka (Quotas & Resource Limits)

## Questions to Consider

1. What's an acceptable consumer lag threshold?
2. How often should you check metrics?
3. When should alerts page someone vs send email?
4. How long should you retain metrics?
5. What's the difference between white-box and black-box monitoring?
