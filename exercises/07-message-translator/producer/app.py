#!/usr/bin/env python3
"""
JSON Order Producer - Legacy System Simulator

Sends orders in JSON format to orders-json topic.
Simulates a legacy system or REST API that produces JSON messages.
"""

import json
import random
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'my-cluster-kafka-bootstrap:9092'
TOPIC = 'orders-json'

# Sample data for realistic orders
PRODUCTS = [
    ('PROD-001', 'Laptop Pro', 1299.99),
    ('PROD-002', 'Wireless Mouse', 29.99),
    ('PROD-003', 'Mechanical Keyboard', 159.99),
    ('PROD-004', 'Monitor 27"', 399.99),
    ('PROD-005', 'USB-C Cable', 19.99),
    ('PROD-006', 'Webcam HD', 89.99),
    ('PROD-007', 'Headphones', 249.99),
    ('PROD-008', 'Desk Lamp', 45.99),
    ('PROD-009', 'Phone Stand', 24.99),
    ('PROD-010', 'Laptop Bag', 79.99)
]

def create_producer():
    """Create Kafka producer with JSON serialization."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # Wait for all replicas
            retries=3,
            max_in_flight_requests_per_connection=1,  # Ensure ordering
            compression_type='gzip'
        )
        logger.info(f"✅ Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
        return producer
    except Exception as e:
        logger.error(f"❌ Failed to create producer: {e}")
        raise

def generate_order(order_number):
    """Generate a random order in JSON format."""
    product_id, product_name, price = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    
    order = {
        'order_id': f'ORD-{order_number:06d}',
        'customer_id': f'CUST-{random.randint(1000, 9999)}',
        'product_id': product_id,
        'quantity': quantity,
        'price': round(price * quantity, 2),
        'timestamp': int(time.time() * 1000)
    }
    
    return order

def on_send_success(record_metadata):
    """Callback for successful send."""
    logger.debug(
        f"✅ Sent to {record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )

def on_send_error(exc):
    """Callback for send errors."""
    logger.error(f"❌ Error sending message: {exc}")

def main():
    """Main producer loop."""
    logger.info("🚀 Starting JSON Order Producer")
    logger.info(f"📤 Publishing to topic: {TOPIC}")
    logger.info(f"📊 Format: JSON (legacy format)")
    logger.info("-" * 60)
    
    producer = create_producer()
    order_count = 0
    
    try:
        while True:
            order_count += 1
            order = generate_order(order_count)
            
            # Use order_id as key for partitioning
            key = order['order_id']
            
            # Send to Kafka
            future = producer.send(
                TOPIC,
                key=key,
                value=order
            )
            
            # Add callbacks
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)
            
            # Log the order
            logger.info(
                f"📦 Sent JSON Order #{order_count}: "
                f"order_id={order['order_id']}, "
                f"product={order['product_id']}, "
                f"quantity={order['quantity']}, "
                f"price=${order['price']:.2f}"
            )
            
            # Flush to ensure delivery
            producer.flush()
            
            # Wait before sending next order
            time.sleep(2)
            
    except KeyboardInterrupt:
        logger.info("\n⏹️  Shutting down producer...")
    except Exception as e:
        logger.error(f"❌ Error in main loop: {e}")
        raise
    finally:
        logger.info(f"📊 Total orders sent: {order_count}")
        producer.close()
        logger.info("👋 Producer closed")

if __name__ == '__main__':
    main()
