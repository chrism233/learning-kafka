#!/usr/bin/env python3
"""
Order Event Producer for Message Filter Pattern
Generates diverse orders for filtering demonstrations
"""

import json
import logging
import os
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration from environment
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'all-orders')
PRODUCE_INTERVAL = int(os.getenv('PRODUCE_INTERVAL', '3'))  # seconds

# Order generation data
CUSTOMER_TIERS = ['basic', 'premium', 'vip']
REGIONS = ['US', 'EU', 'APAC', 'LATAM']
ORDER_TYPES = ['online', 'in-store', 'mobile']
CATEGORIES = ['electronics', 'clothing', 'food', 'books', 'home', 'sports']

# Customer pools by tier
BASIC_CUSTOMERS = [f'CUST-B{i:03d}' for i in range(1, 21)]  # 20 basic
PREMIUM_CUSTOMERS = [f'CUST-P{i:03d}' for i in range(1, 11)]  # 10 premium
VIP_CUSTOMERS = [f'CUST-V{i:03d}' for i in range(1, 6)]  # 5 vip

# Price ranges by category
PRICE_RANGES = {
    'electronics': (50, 3000),
    'clothing': (20, 300),
    'food': (5, 100),
    'books': (10, 60),
    'home': (30, 500),
    'sports': (25, 800)
}

# Regional distribution (simulate real-world patterns)
REGIONAL_WEIGHTS = {
    'US': 0.40,      # 40% US
    'EU': 0.30,      # 30% EU
    'APAC': 0.20,    # 20% APAC
    'LATAM': 0.10    # 10% LATAM
}


def get_customer_by_tier(tier):
    """Get random customer ID for given tier."""
    if tier == 'basic':
        return random.choice(BASIC_CUSTOMERS)
    elif tier == 'premium':
        return random.choice(PREMIUM_CUSTOMERS)
    else:  # vip
        return random.choice(VIP_CUSTOMERS)


def generate_order(order_counter):
    """Generate a realistic order event with diverse properties."""
    
    # Select tier with weighted distribution (80% basic, 15% premium, 5% vip)
    tier = random.choices(
        CUSTOMER_TIERS,
        weights=[0.80, 0.15, 0.05],
        k=1
    )[0]
    
    # Select region with weights
    region = random.choices(
        list(REGIONAL_WEIGHTS.keys()),
        weights=list(REGIONAL_WEIGHTS.values()),
        k=1
    )[0]
    
    # Select category and generate price
    category = random.choice(CATEGORIES)
    min_price, max_price = PRICE_RANGES[category]
    
    # VIP and premium customers tend to buy more expensive items
    if tier == 'vip':
        price_bias = 0.7  # Bias toward higher prices
    elif tier == 'premium':
        price_bias = 0.5
    else:
        price_bias = 0.3  # Basic customers buy more cheaper items
    
    # Generate biased price
    price_range = max_price - min_price
    biased_amount = min_price + (price_range * (random.random() ** (1 / (price_bias + 0.5))))
    
    # Number of items (1-5)
    num_items = random.randint(1, 5)
    
    # Total amount
    amount = round(biased_amount * num_items, 2)
    
    order = {
        'orderId': f'ORD-{order_counter:06d}',
        'customerId': get_customer_by_tier(tier),
        'customerTier': tier,
        'amount': amount,
        'region': region,
        'orderType': random.choice(ORDER_TYPES),
        'category': category,
        'itemCount': num_items,
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'status': 'pending'
    }
    
    return order


def create_producer():
    """Create and configure Kafka producer."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            max_in_flight_requests_per_connection=1,
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        return producer
    except KafkaError as e:
        logger.error(f'Failed to create producer: {e}')
        raise


def format_order_summary(order):
    """Format order for logging."""
    return (
        f"{order['orderId']}: "
        f"${order['amount']:.2f}, "
        f"{order['customerTier']}, "
        f"{order['region']}, "
        f"{order['category']}"
    )


def main():
    """Main producer loop."""
    logger.info('Starting Order Event Producer (Message Filter Pattern)')
    logger.info(f'Topic: {TOPIC_NAME}')
    logger.info(f'Interval: {PRODUCE_INTERVAL} seconds')
    logger.info(f'Generating diverse orders across tiers, regions, and categories')
    
    producer = create_producer()
    order_counter = 1
    
    # Statistics
    stats = {
        'total': 0,
        'by_tier': {'basic': 0, 'premium': 0, 'vip': 0},
        'by_region': {r: 0 for r in REGIONS},
        'high_value': 0  # > $1000
    }
    
    try:
        while True:
            order = generate_order(order_counter)
            
            # Use customer ID as key for consistent partitioning
            key = order['customerId']
            
            logger.info(f'📦 Producing {format_order_summary(order)}')
            
            # Send to Kafka
            future = producer.send(TOPIC_NAME, key=key, value=order)
            
            try:
                record_metadata = future.get(timeout=10)
                logger.info(f'   ✓ Sent to partition {record_metadata.partition}')
                
                # Update stats
                stats['total'] += 1
                stats['by_tier'][order['customerTier']] += 1
                stats['by_region'][order['region']] += 1
                if order['amount'] > 1000:
                    stats['high_value'] += 1
                
                # Log stats every 20 messages
                if order_counter % 20 == 0:
                    logger.info('='*60)
                    logger.info(f"📊 Statistics after {stats['total']} orders:")
                    logger.info(f"   Tiers: Basic={stats['by_tier']['basic']}, "
                              f"Premium={stats['by_tier']['premium']}, "
                              f"VIP={stats['by_tier']['vip']}")
                    logger.info(f"   High-value (>$1000): {stats['high_value']} "
                              f"({100*stats['high_value']/stats['total']:.1f}%)")
                    logger.info(f"   Regions: {', '.join(f'{r}={stats['by_region'][r]}' for r in REGIONS)}")
                    logger.info('='*60)
                
            except KafkaError as e:
                logger.error(f'   ✗ Failed to send: {e}')
            
            order_counter += 1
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
