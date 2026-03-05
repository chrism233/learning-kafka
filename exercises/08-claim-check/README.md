# Exercise 08: Claim Check Pattern

## Enterprise Integration Pattern: Claim Check

**Problem**: How do you send a message that contains a large payload without overwhelming the messaging system?

**Solution**: Store the large payload in external storage (Redis, S3, database) and send only a reference (claim check) in the message. The receiver uses the claim check to retrieve the payload.

## Pattern Overview

Instead of sending large files or documents through Kafka, store them externally and pass only a small reference. This keeps messages small, improves throughput, and allows independent scaling of storage.

```
                     ┌────────────────┐
                     │  Redis / S3    │
        ┌───────────>│  (Payload)     │<──────────┐
        │ Store      └────────────────┘   Retrieve │
        │                                           │
┌───────┴──────┐    ┌──────────────┐    ┌─────────┴──────┐
│   Producer   │───>│ Kafka Topic  │───>│   Consumer     │
│ (claim-check)│    │ (references) │    │ (full payload) │
└──────────────┘    └──────────────┘    └────────────────┘
```

## Learning Objectives

- Store large payloads in external storage
- Send small reference messages via Kafka
- Retrieve payloads on-demand
- Handle storage failures gracefully
- Understand trade-offs (storage cost vs latency)

## Architecture

```
┌──────────────────┐
│  Image Upload    │
│   (Producer)     │
└────┬────────┬────┘
     │        │
     │        └───────> Redis (Store image bytes)
     │                  Key: img-123
     │                  TTL: 24 hours
     │
     ▼
┌────────────────────┐
│  image-events      │ Message: {"imageId": "img-123", 
│     (Topic)        │           "size": 2.5MB,
└─────────┬──────────┘           "format": "PNG"}
          │
          ├──────────> [Thumbnail Generator]
          │             └──> Retrieves from Redis
          │
          └──────────> [AI Analyzer]
                        └──> Retrieves from Redis
```

## Use Case: Image Processing Pipeline

1. User uploads large image (5MB)
2. Producer stores image in Redis
3. Producer sends small message with image ID
4. Multiple consumers retrieve image and process:
   - Thumbnail generation
   - AI object detection
   - Metadata extraction
   - Virus scanning

## Implementation Tasks

### 1. Deploy Redis

Use Redis as claim check storage (stateful workload).

### 2. Image Upload Producer

- Accepts large images (simulated)
- Stores in Redis with expiration time
- Publishes claim check message to Kafka

### 3. Thumbnail Consumer

- Reads claim check from Kafka
- Retrieves image from Redis
- Generates thumbnail (simulated)
- Stores thumbnail back to Redis

### 4. AI Analyzer Consumer

- Reads same claim check
- Retrieves image from Redis
- Runs AI analysis (simulated)
- Publishes results

## Message Format

**Claim Check Message** (Small, ~200 bytes):
```json
{
  "claimCheckId": "img-20260228-abc123",
  "storageType": "redis",
  "storageKey": "images:img-20260228-abc123",
  "metadata": {
    "filename": "vacation-photo.jpg",
    "size": 5242880,
    "contentType": "image/jpeg",
    "uploadedBy": "user-123",
    "timestamp": "2026-02-28T10:30:00Z"
  },
  "expiresAt": "2026-03-01T10:30:00Z"
}
```

**Original Payload** (Large, 5MB stored in Redis):
```
Binary image data...
```

## Real-World Use Cases

- **Video processing**: Store video in S3, process via Kafka events
- **Document processing**: Large PDFs in blob storage, lightweight workflow
- **Backup systems**: File metadata in Kafka, file data in cold storage
- **ML pipelines**: Training data in data lake, job metadata in Kafka
- **Email systems**: Attachments in blob store, email metadata in queue

## Storage Options

| Storage | Best For | Pros | Cons |
|---------|----------|------|------|
| Redis | Temp data, fast access | Very fast, simple | Limited size, expensive |
| S3/Blob | Large files, archives | Cheap, scalable | Higher latency |
| Database | Structured data | Transactions, queries | Slower than Redis |
| NFS/EFS | Shared file systems | Simple, performant | Harder to scale |

## Files

- `k8s/01-redis.yaml` - Redis StatefulSet
- `k8s/02-topic.yaml` - Kafka topic for claim checks
- `producer/app.py` - Image upload simulator
- `consumers/thumbnail/app.py` - Thumbnail generator
- `consumers/ai-analyzer/app.py` - AI analyzer
- `k8s/03-deployments.yaml` - All deployments
- `test.sh` - Testing script

## Testing

```bash
# Deploy everything
bash test.sh

# Watch producer (uploads images)
kubectl logs -f deployment/image-producer -n kafka

# Watch thumbnail service
kubectl logs -f deployment/thumbnail-service -n kafka

# Watch AI analyzer
kubectl logs -f deployment/ai-analyzer -n kafka

# Check Redis
kubectl exec -it redis-0 -n kafka -- redis-cli
> KEYS images:*
> GET images:img-20260228-abc123
```

## Success Criteria

- [ ] Large payloads stored in Redis
- [ ] Small messages flow through Kafka
- [ ] Multiple consumers retrieve same payload
- [ ] Expired entries cleaned from Redis
- [ ] System handles storage failures

## Advanced Challenges

1. **Implement S3 storage** instead of Redis for files >10MB
2. **Add caching layer** so consumers don't fetch repeatedly
3. **Lazy deletion** - remove from storage only after all consumers processed
4. **Chunked storage** - split very large files across multiple keys
5. **Compression** - compress payloads before storage

## Monitoring

Track:
- Kafka message size (should be small)
- Redis memory usage
- Storage retrieval latency
- Missing claim checks (storage already expired)
- Consumer retry rate when payload missing

## Trade-offs

| Aspect | Store in Kafka | Claim Check Pattern |
|--------|---------------|---------------------|
| Message size | Large (up to max.message.bytes) | Small (~1KB) |
| Throughput | Lower | Higher |
| Complexity | Simple | More complex |
| Storage cost | Kafka retention | External storage |
| Retrieval latency | None | Redis: ~1ms, S3: ~50ms |
| Ordering guarantee | Strong | Metadata only |

## Next Steps

Exercise 09: Splitter Pattern

## Questions to Consider

1. What happens if Redis crashes before consumers retrieve payload?
2. How long should claim check data be retained?
3. Should consumers cache retrieved payloads?
4. How to handle partial payload storage failures?
5. When is it better to just send the full payload in Kafka?
