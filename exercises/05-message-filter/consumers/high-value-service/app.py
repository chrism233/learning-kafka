#!/usr/bin/env python3
"""
High-Value Order Filter Consumer
Filters and processes only orders above $1000
"""

import json
import logging
import os
import signal
import sys
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'all-orders')
GROUP_ID = os.getenv('GROUP_ID', 'high-value-orders-group')
HIGH_VALUE_THRESHOLD = float(os.getenv('HIGH_VALUE_THRESHOLD', '1000'))

# Statistics
stats = {
    'total_received': 0,
    'processed': 0,
    'filtered_out': 0
}

# Graceful shutdown
shutdown_requested = False

def signal_handler(sig, frame):
    global shutdown_requested
    logger.info('Shutdown signal received')
    shutdown_requested = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def meets_filter_criteria(order):
    """Check if order meets high-value criteria."""
    return order['amount'] > HIGH_VALUE_THRESHOLD


def process_high_value_order(order):
    """Process a high-value order."""
    logger.info(
        f"💰 Processing high-value order {order['orderId']} "
        f"(${order['amount']:.2f}, {order['customerTier']} customer, {order['region']})"
    )
    
    # Simulate high-value order processing
    # In real system: fraud check, manual review, special handling
    
    actions = []
    
    # Flag for fraud review if very high value
    if order['amount'] > 5000:
        actions.append('🔍 Flagged for fraud review')
    
    # Premium shipping for high-value orders
    actions.append('📦 Assigned premium shipping')
    
    # Notify account manager for VIP customers
    if order['customerTier'] == 'vip':
        actions.append('👤 Account manager notified')
    
    # Insurance for expensive items
    if order['category'] == 'electronics' and order['amount'] > 2000:
        actions.append('🛡️  Insurance added')
    
    for action in actions:
        logger.info(f"   {action}")
    
    logger.info(f"   ✅ High-value order {order['orderId']} processed successfully")


def log_filtered_order(order):
    """Log filtered-out orders."""
    logger.info(
        f"⏭️  Skipped order {order['orderId']} "
        f"(${order['amount']:.2f}) - below ${HIGH_VALUE_THRESHOLD:.0f} threshold"
    )


def log_statistics():
    """Log filtering statistics."""
    if stats['total_received'] == 0:
        return
    
    pass_rate = (stats['processed'] / stats['total_received']) * 100
    
    logger.info('='*70)
    logger.info('📊 HIGH-VALUE FILTER STATISTICS:')
    logger.info(f"   Total messages received: {stats['total_received']}")
    logger.info(f"   ✅ Processed (high-value): {stats['processed']}")
    logger.info(f"   ⏭️  Filtered out (low-value): {stats['filtered_out']}")
    logger.info(f"   Pass rate: {pass_rate:.1f}%")
    logger.info('='*70)


def create_consumer():
    """Create and configure Kafka consumer."""
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            max_poll_records=100,
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        logger.info(f'Subscribed to topic: {TOPIC_NAME}')
        logger.info(f'Consumer group: {GROUP_ID}')
        logger.info(f'Filter threshold: ${HIGH_VALUE_THRESHOLD:.2f}')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    """Main consumer loop with filtering."""
    logger.info('🚀 Starting High-Value Order Filter Consumer')
    
    consumer = create_consumer()
    
    try:
        for message in consumer:
            if shutdown_requested:
                break
            
            order = message.value
            stats['total_received'] += 1
            
            logger.info(
                f"📩 Received message from partition {message.partition} "
                f"at offset {message.offset}"
            )
            
            # FILTER LOGIC: Check if order meets criteria
            if meets_filter_criteria(order):
                # Message passes filter - process it
                process_high_value_order(order)
                stats['processed'] += 1
            else:
                # Message fails filter - skip it
                log_filtered_order(order)
                stats['filtered_out'] += 1
            
            # Log statistics every 25 messages
            if stats['total_received'] % 25 == 0:
                log_statistics()
                
    except KeyboardInterrupt:
        logger.info('Consumer interrupted')
    finally:
        log_statistics()
        logger.info('Closing consumer...')
        consumer.close()
        logger.info('Consumer stopped')


if __name__ == '__main__':
    main()
