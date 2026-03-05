#!/usr/bin/env python3
"""
Premium Order Service
Consumes from premium-orders topic (no filtering needed!)
"""

import json
import logging
import os
import signal
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'premium-orders')
GROUP_ID = os.getenv('GROUP_ID', 'premium-service-group')

stats = {'total_processed': 0, 'by_tier': {'premium': 0, 'vip': 0}}
shutdown_requested = False

def signal_handler(sig, frame):
    global shutdown_requested
    shutdown_requested = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def process_premium_order(order):
    """Process premium/VIP order - NO FILTERING, all messages are relevant!"""
    tier_icon = '👑' if order['customerTier'] == 'vip' else '⭐'
    
    logger.info(
        f"{tier_icon} Processing {order['customerTier'].upper()} order "
        f"{order['orderId']} (${order['amount']:.2f}, {order['region']})"
    )
    
    actions = []
    
    if order['customerTier'] == 'vip':
        actions.append('🎁 Complimentary gift wrapping')
        actions.append('🚀 Next-day shipping (free)')
        actions.append('💎 Triple loyalty points')
        actions.append('📞 Dedicated support line')
    else:
        actions.append('📦 2-day shipping (free)')
        actions.append('⭐ Double loyalty points')
        actions.append('💬 Priority support')
    
    if order['amount'] > 500:
        actions.append('📸 Photo confirmation enabled')
    
    for action in actions:
        logger.info(f"   {action}")
    
    logger.info(f"   ✅ Order {order['orderId']} processed")
    stats['by_tier'][order['customerTier']] += 1


def create_consumer():
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        logger.info(f'Subscribed to: {TOPIC_NAME}')
        logger.info(f'Consumer group: {GROUP_ID}')
        logger.info('💡 No filtering needed - topic contains only premium/VIP orders!')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    logger.info('🚀 Starting Premium Order Service')
    logger.info('   Reading from pre-filtered topic: premium-orders')
    
    consumer = create_consumer()
    
    try:
        for message in consumer:
            if shutdown_requested:
                break
            
            order = message.value
            stats['total_processed'] += 1
            
            logger.info(f"📩 Received from partition {message.partition}, offset {message.offset}")
            
            # NO FILTER LOGIC - just process!
            process_premium_order(order)
            
            if stats['total_processed'] % 10 == 0:
                logger.info(f'📊 Processed {stats["total_processed"]} orders: '
                          f"VIP={stats['by_tier']['vip']}, "
                          f"Premium={stats['by_tier']['premium']}")
                
    except KeyboardInterrupt:
        logger.info('Consumer interrupted')
    finally:
        logger.info(f'Total processed: {stats["total_processed"]}')
        consumer.close()


if __name__ == '__main__':
    main()
