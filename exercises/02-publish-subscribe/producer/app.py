#!/usr/bin/env python3
"""
Order Event Producer
Generates simulated order events and publishes to Kafka topic.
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
TOPIC_NAME = os.getenv('TOPIC_NAME', 'order-events')
PRODUCE_INTERVAL = int(os.getenv('PRODUCE_INTERVAL', '5'))  # seconds

# Sample product catalog
PRODUCTS = [
    {'productId': 'PROD-001', 'name': 'Laptop', 'price': 999.99},
    {'productId': 'PROD-002', 'name': 'Mouse', 'price': 29.99},
    {'productId': 'PROD-003', 'name': 'Keyboard', 'price': 89.99},
    {'productId': 'PROD-004', 'name': 'Monitor', 'price': 399.99},
    {'productId': 'PROD-005', 'name': 'Headphones', 'price': 149.99},
    {'productId': 'PROD-006', 'name': 'Webcam', 'price': 79.99},
    {'productId': 'PROD-007', 'name': 'Desk Chair', 'price': 299.99},
    {'productId': 'PROD-008', 'name': 'USB Cable', 'price': 12.99},
]

# Sample customers
CUSTOMERS = [
    'CUST-001', 'CUST-002', 'CUST-003', 'CUST-004', 'CUST-005',
    'CUST-006', 'CUST-007', 'CUST-008', 'CUST-009', 'CUST-010',
]

order_counter = 0


def generate_order():
    """Generate a random order event."""
    global order_counter
    order_counter += 1
    
    # Random number of items (1-5)
    num_items = random.randint(1, 5)
    items = []
    total_amount = 0
    
    for _ in range(num_items):
        product = random.choice(PRODUCTS)
        quantity = random.randint(1, 3)
        item_total = product['price'] * quantity
        
        items.append({
            'productId': product['productId'],
            'productName': product['name'],
            'quantity': quantity,
            'price': product['price'],
            'subtotal': round(item_total, 2)
        })
        
        total_amount += item_total
    
    order = {
        'orderId': f'ORD-{order_counter:06d}',
        'customerId': random.choice(CUSTOMERS),
        'items': items,
        'amount': round(total_amount, 2),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'status': 'pending'
    }
    
    return order


def delivery_callback(metadata):
    """Callback called once message is delivered."""
    logger.debug(f'Message delivered to partition {metadata.partition} at offset {metadata.offset}')


def create_producer():
    """Create and configure Kafka producer."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Producer configurations for reliability
            acks='all',  # Wait for all replicas to acknowledge
            retries=3,
            max_in_flight_requests_per_connection=1,
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        return producer
    except KafkaError as e:
        logger.error(f'Failed to create producer: {e}')
        raise


def main():
    """Main producer loop."""
    logger.info('Starting Order Event Producer')
    logger.info(f'Topic: {TOPIC_NAME}')
    logger.info(f'Interval: {PRODUCE_INTERVAL} seconds')
    
    # Wait for Kafka to be ready
    time.sleep(10)
    
    producer = create_producer()
    
    try:
        while True:
            # Generate order
            order = generate_order()
            
            # Use orderId as key for partition assignment
            # This ensures all events for same order go to same partition
            key = order['orderId']
            
            logger.info(
                f'Producing order {order["orderId"]} '
                f'for customer {order["customerId"]} '
                f'(${order["amount"]:.2f})'
            )
            
            # Send message asynchronously
            future = producer.send(
                TOPIC_NAME,
                key=key,
                value=order
            )
            
            # Can also use callback for async handling
            future.add_callback(delivery_callback)
            
            # Or block to get result synchronously (for demo purposes)
            try:
                record_metadata = future.get(timeout=10)
                logger.info(f'  → Sent to partition {record_metadata.partition}')
            except KafkaError as e:
                logger.error(f'Failed to send message: {e}')
            
            # Wait before next message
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
