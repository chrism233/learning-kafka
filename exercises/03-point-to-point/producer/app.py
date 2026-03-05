#!/usr/bin/env python3
"""
Job Queue Producer
Generates various types of background jobs and publishes to Kafka.
Simulates a typical job queue system for background processing.
"""

import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka-service:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'job-processing')
PRODUCE_INTERVAL = int(os.getenv('PRODUCE_INTERVAL', '2'))  # seconds

job_counter = 0

# Job types and their configurations
JOB_TYPES = [
    {
        'type': 'image-processing',
        'operations': ['resize', 'compress', 'watermark', 'thumbnail'],
        'priority': 'high',
        'estimate_ms': 2000
    },
    {
        'type': 'report-generation',
        'operations': ['query', 'aggregate', 'format', 'export'],
        'priority': 'medium',
        'estimate_ms': 5000
    },
    {
        'type': 'data-export',
        'operations': ['extract', 'transform', 'compress', 'upload'],
        'priority': 'low',
        'estimate_ms': 10000
    },
    {
        'type': 'email-batch',
        'operations': ['render', 'validate', 'send'],
        'priority': 'high',
        'estimate_ms': 3000
    },
    {
        'type': 'video-transcoding',
        'operations': ['decode', 'transcode', 'encode'],
        'priority': 'medium',
        'estimate_ms': 15000
    },
]


def generate_job():
    """Generate a random background job."""
    global job_counter
    job_counter += 1
    
    # Select random job type
    job_config = random.choice(JOB_TYPES)
    
    job = {
        'jobId': f'JOB-{job_counter:06d}',
        'jobType': job_config['type'],
        'priority': job_config['priority'],
        'payload': {
            'operations': random.sample(
                job_config['operations'], 
                k=random.randint(1, len(job_config['operations']))
            ),
            'estimatedDurationMs': job_config['estimate_ms'],
            'retryCount': 0,
            'maxRetries': 3
        },
        'createdAt': datetime.utcnow().isoformat() + 'Z',
        'status': 'pending'
    }
    
    # Add job-type specific payload
    if job_config['type'] == 'image-processing':
        job['payload']['imageUrl'] = f'https://cdn.example.com/image-{job_counter}.jpg'
        job['payload']['targetSize'] = random.choice(['thumbnail', 'medium', 'large'])
    
    elif job_config['type'] == 'report-generation':
        job['payload']['reportType'] = random.choice(['sales', 'inventory', 'analytics'])
        job['payload']['dateRange'] = {
            'from': '2026-02-01',
            'to': '2026-02-28'
        }
    
    elif job_config['type'] == 'data-export':
        job['payload']['format'] = random.choice(['csv', 'json', 'parquet'])
        job['payload']['recordCount'] = random.randint(1000, 100000)
    
    elif job_config['type'] == 'email-batch':
        job['payload']['recipientCount'] = random.randint(100, 10000)
        job['payload']['template'] = random.choice(['newsletter', 'promotion', 'notification'])
    
    elif job_config['type'] == 'video-transcoding':
        job['payload']['videoUrl'] = f'https://cdn.example.com/video-{job_counter}.mp4'
        job['payload']['targetResolution'] = random.choice(['480p', '720p', '1080p'])
    
    return job


def create_producer():
    """Create and configure Kafka producer."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Producer configurations
            acks='all',
            retries=3,
            max_in_flight_requests_per_connection=5,
            linger_ms=10,  # Batch messages for better throughput
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        return producer
    except KafkaError as e:
        logger.error(f'Failed to create producer: {e}')
        raise


def main():
    """Main producer loop."""
    logger.info('🚀 Starting Job Queue Producer')
    logger.info(f'Topic: {TOPIC_NAME}')
    logger.info(f'Interval: {PRODUCE_INTERVAL} seconds')
    
    # Wait for Kafka to be ready
    time.sleep(10)
    
    producer = create_producer()
    
    try:
        while True:
            # Generate job
            job = generate_job()
            
            # Use jobId as key for partition assignment
            # Jobs with same key go to same partition (ordered processing)
            key = job['jobId']
            
            priority_emoji = {
                'high': '🔴',
                'medium': '🟡', 
                'low': '🟢'
            }.get(job['priority'], '⚪')
            
            logger.info(
                f'{priority_emoji} Producing job {job["jobId"]} '
                f'[{job["jobType"]}] priority={job["priority"]}'
            )
            
            # Send message
            try:
                future = producer.send(
                    TOPIC_NAME,
                    key=key,
                    value=job
                )
                
                # Wait for result
                record_metadata = future.get(timeout=10)
                
                logger.info(
                    f'  ✅ Sent to partition {record_metadata.partition} '
                    f'at offset {record_metadata.offset}'
                )
                
            except KafkaError as e:
                logger.error(f'  ❌ Failed to send job: {e}')
            
            # Wait before next job
            time.sleep(PRODUCE_INTERVAL)
            
    except KeyboardInterrupt:
        logger.info('Shutdown requested')
    finally:
        logger.info('Flushing remaining messages...')
        producer.flush()
        producer.close()
        logger.info('Producer stopped')


if __name__ == '__main__':
    main()
