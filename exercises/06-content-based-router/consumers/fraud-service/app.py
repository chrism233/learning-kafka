#!/usr/bin/env python3
"""
Fraud Check Service
Consumes from high-value-orders topic
"""

import json
import logging
import os
import signal
import random
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'high-value-orders')
GROUP_ID = os.getenv('GROUP_ID', 'fraud-service-group')

stats = {'total_checked': 0, 'flagged': 0, 'cleared': 0}
shutdown_requested = False

def signal_handler(sig, frame):
    global shutdown_requested
    shutdown_requested = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def perform_fraud_check(order):
    """Perform fraud analysis on high-value order."""
    logger.info(
        f"🔍 Fraud check for order {order['orderId']} "
        f"(${order['amount']:.2f}, {order['customerTier']})"
    )
    
    checks = []
    risk_score = 0
    
    # Check 1: Amount threshold
    if order['amount'] > 5000:
        checks.append('⚠️  Very high value (>$5000)')
        risk_score += 30
    elif order['amount'] > 2000:
        checks.append('⚡ High value (>$2000)')
        risk_score += 15
    else:
        checks.append('✓ Moderate value')
        risk_score += 5
    
    # Check 2: Customer tier (premium/vip are lower risk)
    if order['customerTier'] == 'vip':
        checks.append('✓ VIP customer (low risk)')
        risk_score -= 10
    elif order['customerTier'] == 'premium':
        checks.append('✓ Premium customer (low risk)')
        risk_score -= 5
    else:
        checks.append('⚠️  Basic customer with high-value order')
        risk_score += 20
    
    # Check 3: Regional risk (simulated)
    if order['region'] in ['US', 'EU']:
        checks.append('✓ Low-risk region')
        risk_score += 0
    else:
        checks.append('⚡ Medium-risk region')
        risk_score += 10
    
    # Check 4: Velocity check (simulated)
    velocity_ok = random.random() > 0.1  # 90% pass
    if velocity_ok:
        checks.append('✓ Velocity check passed')
    else:
        checks.append('⚠️  Unusual purchase velocity')
        risk_score += 25
    
    # Log all checks
    for check in checks:
        logger.info(f"   {check}")
    
    # Determine outcome
    if risk_score > 40:
        logger.info(f"   🚨 FLAGGED for manual review (risk score: {risk_score})")
        stats['flagged'] += 1
        return 'flagged'
    else:
        logger.info(f"   ✅ CLEARED (risk score: {risk_score})")
        stats['cleared'] += 1
        return 'cleared'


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
        logger.info('💡 Topic contains only high-value orders (>$1000)')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    logger.info('🚀 Starting Fraud Check Service')
    logger.info('   Monitoring high-value-orders topic')
    
    consumer = create_consumer()
    
    try:
        for message in consumer:
            if shutdown_requested:
                break
            
            order = message.value
            stats['total_checked'] += 1
            
            logger.info(f"📩 Received from partition {message.partition}, offset {message.offset}")
            perform_fraud_check(order)
            
            if stats['total_checked'] % 10 == 0:
                flag_rate = (stats['flagged'] / stats['total_checked']) * 100
                logger.info(f'📊 Checked {stats["total_checked"]} orders: '
                          f"Cleared={stats['cleared']}, "
                          f"Flagged={stats['flagged']} ({flag_rate:.1f}%)")
                
    except KeyboardInterrupt:
        logger.info('Consumer interrupted')
    finally:
        logger.info(f'Total checked: {stats["total_checked"]}')
        consumer.close()


if __name__ == '__main__':
    main()
