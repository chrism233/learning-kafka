#!/usr/bin/env python3
"""
Smart Order Producer - Content-Based Router
Routes orders to different topics based on content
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

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
PRODUCE_INTERVAL = int(os.getenv('PRODUCE_INTERVAL', '3'))

# Topic names
PREMIUM_ORDERS_TOPIC = 'premium-orders'
BASIC_ORDERS_TOPIC = 'basic-orders'
HIGH_VALUE_ORDERS_TOPIC = 'high-value-orders'
US_ORDERS_TOPIC = 'us-orders'

# Order generation data (same as Exercise 05)
CUSTOMER_TIERS = ['basic', 'premium', 'vip']
REGIONS = ['US', 'EU', 'APAC', 'LATAM']
ORDER_TYPES = ['online', 'in-store', 'mobile']
CATEGORIES = ['electronics', 'clothing', 'food', 'books', 'home', 'sports']

BASIC_CUSTOMERS = [f'CUST-B{i:03d}' for i in range(1, 21)]
PREMIUM_CUSTOMERS = [f'CUST-P{i:03d}' for i in range(1, 11)]
VIP_CUSTOMERS = [f'CUST-V{i:03d}' for i in range(1, 6)]

PRICE_RANGES = {
    'electronics': (50, 3000),
    'clothing': (20, 300),
    'food': (5, 100),
    'books': (10, 60),
    'home': (30, 500),
    'sports': (25, 800)
}

REGIONAL_WEIGHTS = {'US': 0.40, 'EU': 0.30, 'APAC': 0.20, 'LATAM': 0.10}


def get_customer_by_tier(tier):
    """Get random customer ID for given tier."""
    if tier == 'basic':
        return random.choice(BASIC_CUSTOMERS)
    elif tier == 'premium':
        return random.choice(PREMIUM_CUSTOMERS)
    else:
        return random.choice(VIP_CUSTOMERS)


def generate_order(order_counter):
    """Generate a realistic order event."""
    tier = random.choices(CUSTOMER_TIERS, weights=[0.80, 0.15, 0.05], k=1)[0]
    region = random.choices(list(REGIONAL_WEIGHTS.keys()), 
                           weights=list(REGIONAL_WEIGHTS.values()), k=1)[0]
    category = random.choice(CATEGORIES)
    min_price, max_price = PRICE_RANGES[category]
    
    price_bias = {'vip': 0.7, 'premium': 0.5, 'basic': 0.3}[tier]
    price_range = max_price - min_price
    biased_amount = min_price + (price_range * (random.random() ** (1 / (price_bias + 0.5))))
    num_items = random.randint(1, 5)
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


def determine_routing(order):
    """
    CONTENT-BASED ROUTING LOGIC
    Decide which topic(s) to send order to based on content.
    Returns list of (topic, reason) tuples.
    """
    routes = []
    
    # Rule 1: Route by customer tier (PRIMARY - mutually exclusive)
    if order['customerTier'] in ['premium', 'vip']:
        routes.append((PREMIUM_ORDERS_TOPIC, f"tier: {order['customerTier']}"))
    else:
        routes.append((BASIC_ORDERS_TOPIC, f"tier: {order['customerTier']}"))
    
    # Rule 2: ALSO route high-value orders for fraud check (SECONDARY)
    if order['amount'] > 1000:
        routes.append((HIGH_VALUE_ORDERS_TOPIC, f"amount: ${order['amount']:.2f}"))
    
    # Rule 3: ALSO route US orders for regional fulfillment (SECONDARY)
    if order['region'] == 'US':
        routes.append((US_ORDERS_TOPIC, f"region: {order['region']}"))
    
    return routes


def create_producer():
    """Create Kafka producer."""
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
        f"{order['region']}"
    )


def main():
    """Main producer loop with content-based routing."""
    logger.info('🚀 Starting Smart Order Producer (Content-Based Router)')
    logger.info(f'Interval: {PRODUCE_INTERVAL} seconds')
    logger.info('Routing rules:')
    logger.info('  1. Premium/VIP → premium-orders')
    logger.info('  2. Basic → basic-orders')
    logger.info('  3. Amount > $1000 → high-value-orders (additional)')
    logger.info('  4. US region → us-orders (additional)')
    
    producer = create_producer()
    order_counter = 1
    
    # Statistics
    stats = {
        'total': 0,
        'by_topic': {
            PREMIUM_ORDERS_TOPIC: 0,
            BASIC_ORDERS_TOPIC: 0,
            HIGH_VALUE_ORDERS_TOPIC: 0,
            US_ORDERS_TOPIC: 0
        },
        'multicast': 0  # Orders sent to multiple topics
    }
    
    try:
        while True:
            order = generate_order(order_counter)
            key = order['customerId']
            
            logger.info(f'📦 Order {format_order_summary(order)}')
            
            # CONTENT-BASED ROUTING: Determine target topics
            routes = determine_routing(order)
            
            # Log routing decision
            for topic, reason in routes:
                logger.info(f'   → {topic} ({reason})')
            
            # Send to each determined topic
            for topic, reason in routes:
                try:
                    future = producer.send(topic, key=key, value=order)
                    record_metadata = future.get(timeout=10)
                    
                    # Update stats
                    stats['by_topic'][topic] += 1
                    
                except KafkaError as e:
                    logger.error(f'   ✗ Failed to send to {topic}: {e}')
            
            stats['total'] += 1
            if len(routes) > 1:
                stats['multicast'] += 1
            
            # Log routing summary every 20 orders
            if order_counter % 20 == 0:
                logger.info('='*70)
                logger.info(f'📊 ROUTING SUMMARY after {stats["total"]} orders:')
                for topic, count in stats['by_topic'].items():
                    logger.info(f'   {topic}: {count} messages')
                multicast_pct = (stats['multicast'] / stats['total']) * 100
                logger.info(f'   Multicast: {stats["multicast"]} orders ({multicast_pct:.1f}%)')
                logger.info('='*70)
            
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
