#!/usr/bin/env python3
"""
Premium Customer Filter Consumer
Filters and processes only orders from premium and VIP customers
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
GROUP_ID = os.getenv('GROUP_ID', 'premium-customer-group')
PREMIUM_TIERS = ['premium', 'vip']

# Statistics
stats = {
    'total_received': 0,
    'processed': 0,
    'filtered_out': 0,
    'by_tier': {'premium': 0, 'vip': 0}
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
    """Check if order is from premium or VIP customer."""
    return order['customerTier'] in PREMIUM_TIERS


def process_premium_order(order):
    """Process a premium customer order."""
    tier_icon = '👑' if order['customerTier'] == 'vip' else '⭐'
    
    logger.info(
        f"{tier_icon} Processing {order['customerTier'].upper()} customer order "
        f"{order['orderId']} (${order['amount']:.2f}, {order['region']})"
    )
    
    # Simulate premium customer processing
    # In real system: expedited shipping, dedicated support, loyalty points
    
    actions = []
    
    # VIP customers get extra perks
    if order['customerTier'] == 'vip':
        actions.append('🎁 Complimentary gift wrapping added')
        actions.append('🚀 Next-day shipping (free)')
        actions.append('💎 Triple loyalty points')
        actions.append('📞 Dedicated support line assigned')
    else:  # premium
        actions.append('📦 2-day shipping (free)')
        actions.append('⭐ Double loyalty points')
        actions.append('💬 Priority support assigned')
    
    # Special handling for high-value premium orders
    if order['amount'] > 500:
        actions.append('📸 Photo confirmation enabled')
    
    # Regional perks
    if order['region'] == 'US':
        actions.append('🏪 Option for in-store pickup')
    
    for action in actions:
        logger.info(f"   {action}")
    
    logger.info(f"   ✅ Premium order {order['orderId']} processed successfully")
    
    # Update tier stats
    stats['by_tier'][order['customerTier']] += 1


def log_filtered_order(order):
    """Log filtered-out orders."""
    logger.info(
        f"⏭️  Skipped order {order['orderId']} "
        f"({order['customerTier']} customer) - not premium/VIP"
    )


def log_statistics():
    """Log filtering statistics."""
    if stats['total_received'] == 0:
        return
    
    pass_rate = (stats['processed'] / stats['total_received']) * 100
    
    logger.info('='*70)
    logger.info('📊 PREMIUM CUSTOMER FILTER STATISTICS:')
    logger.info(f"   Total messages received: {stats['total_received']}")
    logger.info(f"   ✅ Processed (premium/VIP): {stats['processed']}")
    logger.info(f"      - VIP customers: {stats['by_tier']['vip']}")
    logger.info(f"      - Premium customers: {stats['by_tier']['premium']}")
    logger.info(f"   ⏭️  Filtered out (basic): {stats['filtered_out']}")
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
        logger.info(f'Filter criteria: customerTier in {PREMIUM_TIERS}')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    """Main consumer loop with filtering."""
    logger.info('🚀 Starting Premium Customer Filter Consumer')
    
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
            
            # FILTER LOGIC: Check if order is from premium customer
            if meets_filter_criteria(order):
                # Message passes filter - process it
                process_premium_order(order)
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
