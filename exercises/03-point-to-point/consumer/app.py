#!/usr/bin/env python3
"""
Job Processor Consumer (Worker)
Competes with other workers in the same consumer group to process jobs.
Demonstrates Point-to-Point / Competing Consumers pattern.
"""

import json
import time
import random
import logging
import os
import socket
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka-service:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'job-processing')
GROUP_ID = os.getenv('GROUP_ID', 'job-processor-group')

# Worker identification
WORKER_ID = socket.gethostname()  # Pod name in Kubernetes
processed_count = 0


def process_job(job):
    """
    Process a background job.
    Simulates actual work being done.
    """
    global processed_count
    
    job_id = job['jobId']
    job_type = job['jobType']
    priority = job['priority']
    operations = job['payload'].get('operations', [])
    estimated_duration = job['payload'].get('estimatedDurationMs', 1000)
    
    priority_emoji = {
        'high': '🔴',
        'medium': '🟡',
        'low': '🟢'
    }.get(priority, '⚪')
    
    logger.info(
        f'{priority_emoji} [{WORKER_ID}] Processing job {job_id} '
        f'[{job_type}] priority={priority}'
    )
    
    # Simulate processing each operation
    for idx, operation in enumerate(operations, 1):
        logger.info(f'  └─ Step {idx}/{len(operations)}: {operation}...')
        
        # Simulate work (scaled down for demo)
        work_time = estimated_duration / (len(operations) * 1000)  # Convert to seconds
        time.sleep(min(work_time, 2))  # Cap at 2 seconds for demo
    
    processed_count += 1
    
    logger.info(
        f'✅ [{WORKER_ID}] Completed job {job_id} '
        f'(Total processed: {processed_count})'
    )


def on_partitions_assigned(consumer, partitions):
    """Callback when partitions are assigned to this consumer."""
    partition_ids = [p.partition for p in partitions]
    logger.info(
        f'🎯 [{WORKER_ID}] Assigned partitions: {partition_ids}'
    )


def on_partitions_revoked(consumer, partitions):
    """Callback when partitions are revoked from this consumer."""
    partition_ids = [p.partition for p in partitions]
    logger.info(
        f'❌ [{WORKER_ID}] Revoked partitions: {partition_ids} (Rebalancing...)'
    )


def create_consumer():
    """Create and configure Kafka consumer."""
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            # Deserialize messages
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            # Consumer configurations
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual commit for reliability
            session_timeout_ms=30000,  # 30 seconds
            heartbeat_interval_ms=10000,  # 10 seconds
            max_poll_interval_ms=300000,  # 5 minutes (jobs can be slow)
            max_poll_records=1,  # Process one job at a time for demo
        )
        
        # Subscribe with rebalance listeners
        consumer.subscribe(
            [TOPIC_NAME],
            on_partitions_assigned=on_partitions_assigned,
            on_partitions_revoked=on_partitions_revoked
        )
        
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        logger.info(f'Worker ID: {WORKER_ID}')
        logger.info(f'Consumer group: {GROUP_ID}')
        logger.info(f'Subscribed to topic: {TOPIC_NAME}')
        
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    """Main consumer loop."""
    logger.info(f'🚀 Starting Job Processor Worker: {WORKER_ID}')
    logger.info(f'Consumer Group: {GROUP_ID}')
    
    # Wait for Kafka to be ready
    time.sleep(10)
    
    consumer = create_consumer()
    
    try:
        logger.info(f'👷 [{WORKER_ID}] Ready to process jobs...')
        
        for message in consumer:
            logger.info(
                f'📨 [{WORKER_ID}] Received job from partition {message.partition} '
                f'at offset {message.offset}'
            )
            
            job = message.value
            
            try:
                # Process the job
                process_job(job)
                
                # Commit offset after successful processing
                consumer.commit()
                logger.debug(f'Committed offset {message.offset}')
                
            except Exception as e:
                logger.error(f'❌ [{WORKER_ID}] Error processing job: {e}')
                # Don't commit offset - message will be reprocessed
                # In production, might want to send to DLQ after max retries
                
    except KeyboardInterrupt:
        logger.info(f'Shutdown requested for {WORKER_ID}')
    finally:
        logger.info(f'Closing consumer {WORKER_ID}...')
        logger.info(f'Final count: {processed_count} jobs processed')
        consumer.close()
        logger.info(f'Worker {WORKER_ID} stopped')


if __name__ == '__main__':
    main()
