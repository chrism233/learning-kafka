# Exercise 07: Message Translator + Schema Registry 🔄

## Overview

Learn how to transform messages between different formats (JSON ↔ Avro) using a **Message Translator** pattern, while leveraging **Confluent Schema Registry** for schema management and evolution.

## What You'll Learn

- Deploy and configure Confluent Schema Registry
- Work with Avro schemas
- Transform JSON messages to Avro format
- Schema evolution strategies (backward, forward, full compatibility)
- Schema versioning in production
- Message translation patterns
- Best practices for schema management

## Architecture

```
JSON Producer → orders-json topic → Translator → orders-avro topic → Avro Consumer
                                         ↓
                                  Schema Registry
                                  (schema storage & validation)
```

## Why This Pattern?

### Problem Without Schema Registry
- No schema enforcement → bad data gets through
- Schema changes break consumers unpredictably  
- No schema versioning or evolution
- Documentation drift (code ≠ docs)

### Solution: Schema Registry + Message Translator
- **Centralized Schema Management**: Single source of truth
- **Schema Validation**: Reject invalid messages at write time
- **Schema Evolution**: Safely evolve schemas over time
- **Compatibility Checking**: Prevent breaking changes
- **Automatic Serialization**: No manual encoding/decoding

### Real-World Use Cases
1. **Legacy Integration**: Translate old JSON APIs to modern Avro
2. **Multi-Format Support**: Support both JSON and Avro clients
3. **Schema Evolution**: Add fields without breaking existing consumers
4. **Data Governance**: Enforce schema contracts across teams

## Components

### 1. JSON Producer
- Sends orders in JSON format to `orders-json` topic
- Simulates legacy system or REST API integration
- No schema enforcement

### 2. Message Translator
- Consumes from `orders-json` topic
- Validates against Avro schema
- Transforms JSON → Avro
- Publishes to `orders-avro` topic
- Registers schemas with Schema Registry

### 3. Avro Consumer
- Consumes from `orders-avro` topic
- Automatically deserializes using Schema Registry
- Type-safe processing

### 4. Schema Registry
- Stores Avro schemas
- Validates schema compatibility
- Provides schema versions
- HTTP API for schema operations

## Avro vs JSON

| Feature | JSON | Avro |
|---------|------|------|
| **Size** | Larger (text) | Smaller (binary) |
| **Speed** | Slower | Faster |
| **Schema** | External/optional | Embedded in data |
| **Evolution** | Manual | Built-in compatibility checks |
| **Type Safety** | Runtime | Compile-time + runtime |
| **Human Readable** | Yes ✅ | No (binary) |
| **Best For** | APIs, debugging | High-volume data, storage |

**When to use each**:
- **JSON**: External APIs, debugging, human readability
- **Avro**: Internal Kafka topics, high throughput, storage efficiency

## Schema Evolution Strategies

### Backward Compatibility (Default)
New schema can read data written with old schema.

**Example**: Add optional field
```json
// v1
{"name": "string", "price": "float"}

// v2 (backward compatible)
{"name": "string", "price": "float", "description": "string" = ""}
```

**Use when**: Consumers upgrade before producers

### Forward Compatibility
Old schema can read data written with new schema.

**Example**: Delete optional field
```json
// v1
{"name": "string", "price": "float", "category": "string"}

// v2 (forward compatible)
{"name": "string", "price": "float"}
```

**Use when**: Producers upgrade before consumers

### Full Compatibility
Both backward and forward compatible.

**Example**: Add optional field with default
```json
// Only add optional fields, never remove or change types
```

**Use when**: Rolling deployments, zero-downtime

### Breaking Changes (Avoid!)
- Change field type (string → int)
- Rename field
- Remove required field

**If you must**: Create new topic with v2 suffix

## Prerequisites

- Completed Exercise 01 (Message Channel)
- Completed Exercise 02 (Publish-Subscribe)
- Kafka cluster running on k3s
- Python 3.8+ knowledge
- Understanding of serialization

## Time Estimate

**4-5 hours**

## Step 1: Understanding the Schemas

### Order Schema v1 (Basic)

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example.ecommerce",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "customer_id", "type": "string"},
    {"name": "product_id", "type": "string"},
    {"name": "quantity", "type": "int"},
    {"name": "price", "type": "float"},
    {"name": "timestamp", "type": "long"}
  ]
}
```

### Order Schema v2 (Evolved - Backward Compatible)

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example.ecommerce",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "customer_id", "type": "string"},
    {"name": "product_id", "type": "string"},
    {"name": "quantity", "type": "int"},
    {"name": "price", "type": "float"},
    {"name": "timestamp", "type": "long"},
    {"name": "customer_email", "type": ["null", "string"], "default": null},
    {"name": "shipping_address", "type": ["null", "string"], "default": null}
  ]
}
```

**Changes**:
- Added `customer_email` (optional, nullable)
- Added `shipping_address` (optional, nullable)
- Both have `default: null` for backward compatibility

## Step 2: Deploy Schema Registry

```bash
kubectl apply -f k8s/01-schema-registry.yaml
```

**What it does**:
- Deploys Confluent Schema Registry
- Creates service for schema registry API
- Configures to use Kafka for schema storage

**Verify it's running**:
```bash
kubectl get pods -n kafka | grep schema-registry

# Check logs
kubectl logs -f deployment/schema-registry -n kafka

# Test API (port-forward first)
kubectl port-forward svc/schema-registry 8081:8081 -n kafka
curl http://localhost:8081/subjects
```

## Step 3: Create Topics

```bash
kubectl apply -f k8s/02-topics.yaml
```

Creates:
- `orders-json`: JSON format orders (input)
- `orders-avro`: Avro format orders (output)

## Step 4: Deploy Producer, Translator, Consumer

```bash
# Deploy JSON producer (legacy format)
kubectl apply -f k8s/03-producer.yaml

# Deploy translator (JSON → Avro)
kubectl apply -f k8s/04-translator.yaml

# Deploy Avro consumer
kubectl apply -f k8s/05-consumer.yaml
```

## Step 5: Monitor the Flow

```bash
# Watch all pods
kubectl get pods -n kafka -l app=exercise-07 --watch

# Producer logs (JSON messages)
kubectl logs -f deployment/json-producer -n kafka

# Translator logs (transformation)
kubectl logs -f deployment/message-translator -n kafka

# Consumer logs (Avro messages)
kubectl logs -f deployment/avro-consumer -n kafka
```

**Expected output**:
```
[Producer] Sent JSON order: {"order_id": "ORD-001", "customer_id": "CUST-100", ...}
[Translator] Received JSON, converting to Avro...
[Translator] Registered schema version: 1
[Translator] Sent Avro order: order_id=ORD-001
[Consumer] Received Avro order: Order(order_id='ORD-001', customer_id='CUST-100', ...)
```

## Step 6: Test Schema Evolution

### Register v2 Schema

```bash
# Port-forward schema registry
kubectl port-forward svc/schema-registry 8081:8081 -n kafka

# Register evolved schema (v2)
curl -X POST http://localhost:8081/subjects/orders-avro-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d @schemas/order_v2.json

# Check compatibility
curl -X POST http://localhost:8081/compatibility/subjects/orders-avro-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d @schemas/order_v2.json
```

**Expected response**:
```json
{"is_compatible": true}
```

### Update Translator to Use v2

The translator automatically picks up new schema versions!

**Observe**:
1. Old consumers (v1) still work (backward compatibility)
2. New translator writes v2 messages
3. Old translator can still read v2 messages

## Step 7: Run Test Suite

```bash
# Linux/Mac
./test.sh

# Windows
.\test.ps1
```

**Tests**:
1. ✅ Schema Registry is responding
2. ✅ Topics exist
3. ✅ Producer sending JSON orders
4. ✅ Translator converting to Avro
5. ✅ Consumer receiving Avro messages
6. ✅ Schema compatibility checks
7. ✅ Message count matches (no data loss)

## Understanding the Code

### Producer (JSON)

```python
# Simple JSON producer
message = {
    "order_id": f"ORD-{i:04d}",
    "customer_id": f"CUST-{random.randint(100, 999)}",
    "product_id": f"PROD-{random.randint(1, 50)}",
    "quantity": random.randint(1, 10),
    "price": round(random.uniform(10, 1000), 2),
    "timestamp": int(time.time() * 1000)
}

producer.send('orders-json', value=message)
```

### Translator (JSON → Avro)

```python
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer, AvroConsumer

# Load Avro schema
value_schema = avro.load('schemas/order.avsc')

# Create Avro producer with Schema Registry
avro_producer = AvroProducer({
    'bootstrap.servers': 'my-cluster-kafka-bootstrap:9092',
    'schema.registry.url': 'http://schema-registry:8081'
}, default_value_schema=value_schema)

# Consume JSON, produce Avro
for json_message in json_consumer:
    # Transform JSON to Avro-compatible dict
    avro_message = json_message  # Same structure
    
    # Schema Registry automatically:
    # 1. Validates against schema
    # 2. Serializes to Avro binary
    # 3. Adds schema ID to message
    avro_producer.produce(
        topic='orders-avro',
        value=avro_message
    )
```

### Consumer (Avro)

```python
from confluent_kafka.avro import AvroConsumer

avro_consumer = AvroConsumer({
    'bootstrap.servers': 'my-cluster-kafka-bootstrap:9092',
    'group.id': 'avro-consumer-group',
    'schema.registry.url': 'http://schema-registry:8081',
    'auto.offset.reset': 'earliest'
})

for message in avro_consumer:
    # Automatically deserialized from Avro to dict
    order = message.value
    print(f"Order: {order['order_id']}, Price: {order['price']}")
```

## Schema Registry Operations

### List All Subjects

```bash
curl http://localhost:8081/subjects
```

Output: `["orders-avro-value"]`

### Get Schema Versions

```bash
curl http://localhost:8081/subjects/orders-avro-value/versions
```

Output: `[1, 2]`

### Get Specific Schema

```bash
curl http://localhost:8081/subjects/orders-avro-value/versions/1
```

### Delete Schema (Soft Delete)

```bash
curl -X DELETE http://localhost:8081/subjects/orders-avro-value/versions/1
```

### Check Compatibility Mode

```bash
curl http://localhost:8081/config/orders-avro-value
```

Output: `{"compatibilityLevel":"BACKWARD"}`

### Change Compatibility Mode

```bash
curl -X PUT http://localhost:8081/config/orders-avro-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "FULL"}'
```

## Best Practices

### Schema Design
✅ Use meaningful field names  
✅ Add documentation in schema  
✅ Use nullable types for optional fields  
✅ Provide default values  
✅ Version your schemas (don't mutate existing)  

### Evolution
✅ Always test compatibility before deploying  
✅ Use BACKWARD for most cases  
✅ Gradual rollout: consumers first, then producers  
✅ Keep old schema versions for rollback  

### Production
✅ Enable authentication on Schema Registry  
✅ Backup schema registry (it stores schemas in Kafka `_schemas` topic)  
✅ Monitor schema registry health  
✅ Use namespaces for multi-tenant scenarios  
✅ Document breaking changes clearly  

### Performance
✅ Cache schemas in producers/consumers  
✅ Use Avro for high-throughput topics  
✅ Compress Avro messages (already small, but helps)  
✅ Schema Registry is critical path - make it highly available  

## Common Issues & Solutions

### Issue 1: "Schema not found"
**Cause**: Schema Registry not reachable  
**Fix**: Check service name, ensure Schema Registry is running
```bash
kubectl get svc schema-registry -n kafka
kubectl logs deployment/schema-registry -n kafka
```

### Issue 2: "Incompatible schema"
**Cause**: Breaking change detected  
**Fix**: Make change backward compatible or create new topic
```bash
# Check what failed
curl http://localhost:8081/subjects/orders-avro-value/versions/latest
```

### Issue 3: "Failed to deserialize"
**Cause**: Schema ID mismatch or corrupt message  
**Fix**: Ensure producer and consumer use same Schema Registry
```bash
# Check consumer is pointing to correct Schema Registry
kubectl describe pod <consumer-pod> -n kafka | grep SCHEMA_REGISTRY
```

### Issue 4: Messages stuck in JSON topic
**Cause**: Translator not running or failing  
**Fix**: Check translator logs
```bash
kubectl logs -f deployment/message-translator -n kafka
```

## Clean Up

```bash
# Delete deployments
kubectl delete -f k8s/

# Delete topics (optional)
kubectl delete kafkatopic orders-json orders-avro -n kafka
```

## Advanced Challenges

1. **Schema Registry HA**: Deploy 3 replicas of Schema Registry
2. **Custom Validation**: Add custom validation logic in translator
3. **Multiple Formats**: Support Protobuf in addition to Avro
4. **Schema Governance**: Implement approval workflow for schema changes
5. **Dead Letter Queue**: Send incompatible messages to DLQ
6. **Monitoring**: Add Prometheus metrics for translation success/failure rate

## Key Takeaways

✅ **Schema Registry is critical** for production Kafka deployments  
✅ **Avro reduces message size** by 30-50% vs JSON  
✅ **Schema evolution must be planned** - test compatibility!  
✅ **Message Translator pattern** enables legacy system integration  
✅ **Type safety** prevents runtime errors with Avro  
✅ **Backward compatibility** is safest evolution strategy  

## Next Steps

- **Exercise 08**: Claim Check pattern (external storage for large payloads)
- Learn **Confluent Schema Registry REST API** in depth
- Explore **Protobuf** as alternative to Avro
- Understand **Schema Registry internals** (`_schemas` topic)

## References

- [Confluent Schema Registry Docs](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- [Schema Evolution Best Practices](https://docs.confluent.io/platform/current/schema-registry/avro.html)
- [Enterprise Integration Patterns: Message Translator](https://www.enterpriseintegrationpatterns.com/patterns/messaging/MessageTranslator.html)

---

**Congratulations!** 🎉 You've mastered message translation and schema management - essential skills for production Kafka systems!
