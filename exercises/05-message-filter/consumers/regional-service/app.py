#!/usr/bin/env python3
"""
Regional Filter Consumer
Filters and processes only orders from US region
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
GROUP_ID = os.getenv('GROUP_ID', 'us-regional-group')
TARGET_REGION = os.getenv('TARGET_REGION', 'US')

# Statistics
stats = {
    'total_received': 0,
    'processed': 0,
    'filtered_out': 0,
    'by_region': {}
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
    """Check if order is from target region."""
    return order['region'] == TARGET_REGION


def process_regional_order(order):
    """Process a regional order."""
    logger.info(
        f"🇺🇸 Processing {TARGET_REGION} order {order['orderId']} "
        f"(${order['amount']:.2f}, {order['customerTier']}, {order['orderType']})"
    )
    
    # Simulate regional order processing
    # In real system: route to regional warehouse, local shipping
    
    actions = []
    
    # Assign to nearest fulfillment center
    fulfillment_centers = {
        'electronics': 'Dallas, TX',
        'clothing': 'Los Angeles, CA',
        'food': 'Chicago, IL',
        'books': 'Seattle, WA',
        'home': 'Atlanta, GA',
        'sports': 'Denver, CO'
    }
    
    fc = fulfillment_centers.get(order['category'], 'Memphis, TN')
    actions.append(f'🏭 Routed to {fc} fulfillment center')
    
    # Shipping options based on order type
    if order['orderType'] == 'online':
        actions.append('📦 Standard USPS shipping')
    elif order['orderType'] == 'mobile':
        actions.append('📱 Mobile order - SMS tracking enabled')
    else:  # in-store
        actions.append('🏪 In-store pickup prepared')
    
    # Local payment processing
    actions.append('💳 Processing via US payment gateway')
    
    # Sales tax calculation
    actions.append('💰 State sales tax calculated')
    
    # Express shipping for high-value orders
    if order['amount'] > 1000:
        actions.append('🚀 Upgraded to FedEx Express')
    
    for action in actions:
        logger.info(f"   {action}")
    
    logger.info(f"   ✅ US order {order['orderId']} processed successfully")


def log_filtered_order(order):
    """Log filtered-out orders."""
    logger.info(
        f"⏭️  Skipped order {order['orderId']} "
        f"({order['region']}) - not {TARGET_REGION} region"
    )
    
    # Track which regions we're filtering out
    if order['region'] not in stats['by_region']:
        stats['by_region'][order['region']] = 0
    stats['by_region'][order['region']] += 1


def log_statistics():
    """Log filtering statistics."""
    if stats['total_received'] == 0:
        return
    
    pass_rate = (stats['processed'] / stats['total_received']) * 100
    
    logger.info('='*70)
    logger.info(f'📊 {TARGET_REGION} REGIONAL FILTER STATISTICS:')
    logger.info(f"   Total messages received: {stats['total_received']}")
    logger.info(f"   ✅ Processed ({TARGET_REGION}): {stats['processed']}")
    logger.info(f"   ⏭️  Filtered out (other regions): {stats['filtered_out']}")
    
    if stats['by_region']:
        logger.info("   Filtered by region:")
        for region, count in sorted(stats['by_region'].items()):
            logger.info(f"      - {region}: {count}")
    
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
        logger.info(f'Filter criteria: region == {TARGET_REGION}')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    """Main consumer loop with filtering."""
    logger.info(f'🚀 Starting {TARGET_REGION} Regional Filter Consumer')
    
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
            
            # FILTER LOGIC: Check if order is from target region
            if meets_filter_criteria(order):
                # Message passes filter - process it
                process_regional_order(order)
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
