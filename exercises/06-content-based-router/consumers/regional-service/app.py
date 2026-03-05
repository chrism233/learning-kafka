#!/usr/bin/env python3
"""
Regional Order Service (US)
Consumes from us-orders topic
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
TOPIC_NAME = os.getenv('TOPIC_NAME', 'us-orders')
GROUP_ID = os.getenv('GROUP_ID', 'regional-service-group')

stats = {'total_processed': 0}
shutdown_requested = False

def signal_handler(sig, frame):
    global shutdown_requested
    shutdown_requested = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def process_us_order(order):
    """Process US regional order."""
    logger.info(
        f"🇺🇸 Processing US order {order['orderId']} "
        f"(${order['amount']:.2f}, {order['customerTier']})"
    )
    
    # Route to fulfillment center
    fulfillment_centers = {
        'electronics': 'Dallas, TX',
        'clothing': 'Los Angeles, CA',
        'food': 'Chicago, IL',
        'books': 'Seattle, WA',
        'home': 'Atlanta, GA',
        'sports': 'Denver, CO'
    }
    
    fc = fulfillment_centers.get(order['category'], 'Memphis, TN')
    actions = [
        f'🏭 Routed to {fc} fulfillment center',
        '💳 US payment gateway',
        '💰 State sales tax calculated'
    ]
    
    if order['orderType'] == 'in-store':
        actions.append('🏪 In-store pickup available')
    else:
        actions.append('📦 USPS shipping')
    
    if order['amount'] > 1000:
        actions.append('🚀 Upgraded to FedEx Express')
    
    for action in actions:
        logger.info(f"   {action}")
    
    logger.info(f"   ✅ Order {order['orderId']} routed")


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
        logger.info('💡 Topic contains only US orders')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    logger.info('🚀 Starting US Regional Order Service')
    
    consumer = create_consumer()
    
    try:
        for message in consumer:
            if shutdown_requested:
                break
            
            order = message.value
            stats['total_processed'] += 1
            
            logger.info(f"📩 Received from partition {message.partition}, offset {message.offset}")
            process_us_order(order)
            
            if stats['total_processed'] % 10 == 0:
                logger.info(f'📊 Total processed: {stats["total_processed"]} US orders')
                
    except KeyboardInterrupt:
        logger.info('Consumer interrupted')
    finally:
        logger.info(f'Total processed: {stats["total_processed"]}')
        consumer.close()


if __name__ == '__main__':
    main()
