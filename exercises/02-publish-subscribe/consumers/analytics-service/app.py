#!/usr/bin/env python3
"""
Analytics Service Consumer
Receives order events and records metrics for business intelligence.
"""

import json
import time
import logging
import os
from datetime import datetime
from collections import defaultdict
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka-service:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'order-events')
GROUP_ID = os.getenv('GROUP_ID', 'analytics-service-group')

# Metrics storage (in production, this would be a time-series DB like Prometheus/InfluxDB)
metrics = {
    'total_orders': 0,
    'total_revenue': 0.0,
    'orders_by_customer': defaultdict(int),
    'revenue_by_customer': defaultdict(float),
    'product_sales': defaultdict(int),
    'orders_by_hour': defaultdict(int),
}


def record_metrics(order):
    """
    Record order metrics for analytics.
    In production, this would push to Prometheus, InfluxDB, or data warehouse.
    """
    order_id = order['orderId']
    customer_id = order['customerId']
    amount = order['amount']
    timestamp = order['timestamp']
    
    # Update aggregate metrics
    metrics['total_orders'] += 1
    metrics['total_revenue'] += amount
    metrics['orders_by_customer'][customer_id] += 1
    metrics['revenue_by_customer'][customer_id] += amount
    
    # Track product sales
    for item in order['items']:
        product_id = item['productId']
        quantity = item['quantity']
        metrics['product_sales'][product_id] += quantity
    
    # Track orders by hour
    try:
        order_time = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
        hour_key = order_time.strftime('%Y-%m-%d %H:00')
        metrics['orders_by_hour'][hour_key] += 1
    except Exception as e:
        logger.warning(f'Failed to parse timestamp: {e}')
    
    logger.info(
        f'📊 Recorded metrics for order {order_id} '
        f'(Customer: {customer_id}, Amount: ${amount:.2f})'
    )


def print_summary():
    """Print current metrics summary."""
    logger.info('=' * 60)
    logger.info('📈 ANALYTICS SUMMARY')
    logger.info('=' * 60)
    logger.info(f'Total Orders: {metrics["total_orders"]}')
    logger.info(f'Total Revenue: ${metrics["total_revenue"]:.2f}')
    logger.info(f'Average Order Value: ${metrics["total_revenue"] / max(metrics["total_orders"], 1):.2f}')
    logger.info(f'Unique Customers: {len(metrics["orders_by_customer"])}')
    
    if metrics['orders_by_customer']:
        top_customer = max(metrics['orders_by_customer'].items(), key=lambda x: x[1])
        logger.info(f'Top Customer: {top_customer[0]} ({top_customer[1]} orders)')
    
    if metrics['product_sales']:
        top_product = max(metrics['product_sales'].items(), key=lambda x: x[1])
        logger.info(f'Top Product: {top_product[0]} ({top_product[1]} units sold)')
    
    logger.info('=' * 60)


def process_order(order):
    """Process an order event."""
    order_id = order['orderId']
    
    logger.info(f'📈 Processing order {order_id} for analytics')
    
    try:
        # Record metrics
        record_metrics(order)
        
        # Every 10 orders, print summary
        if metrics['total_orders'] % 10 == 0:
            print_summary()
        
        logger.info(f'✅ Order {order_id} metrics recorded')
        
    except Exception as e:
        logger.error(f'❌ Failed to record metrics for order {order_id}: {e}')
        raise


def create_consumer():
    """Create and configure Kafka consumer."""
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            session_timeout_ms=30000,
            max_poll_records=10,
            max_poll_interval_ms=300000,
        )
        logger.info(f'Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}')
        logger.info(f'Consumer group: {GROUP_ID}')
        logger.info(f'Subscribed to topic: {TOPIC_NAME}')
        return consumer
    except KafkaError as e:
        logger.error(f'Failed to create consumer: {e}')
        raise


def main():
    """Main consumer loop."""
    logger.info('🚀 Starting Analytics Service Consumer')
    
    # Wait for Kafka to be ready
    time.sleep(10)
    
    consumer = create_consumer()
    
    try:
        for message in consumer:
            logger.info(
                f'📩 Received message from partition {message.partition} '
                f'at offset {message.offset}'
            )
            
            order = message.value
            
            try:
                # Process the order
                process_order(order)
                
                # Commit offset after successful processing
                consumer.commit()
                logger.debug(f'Committed offset {message.offset}')
                
            except Exception as e:
                logger.error(f'Error processing message: {e}')
                # Don't commit - message will be reprocessed
                
    except KeyboardInterrupt:
        logger.info('Shutdown requested')
        # Print final summary
        print_summary()
    finally:
        logger.info('Closing consumer...')
        consumer.close()
        logger.info('Consumer stopped')


if __name__ == '__main__':
    main()
