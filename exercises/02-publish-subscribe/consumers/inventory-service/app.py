#!/usr/bin/env python3
"""
Inventory Service Consumer
Receives order events and updates stock levels.
"""

import json
import time
import logging
import os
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
GROUP_ID = os.getenv('GROUP_ID', 'inventory-service-group')

# Inventory database (in production, this would be a real database)
# Initialize with stock levels
inventory = {
    'PROD-001': 100,  # Laptop
    'PROD-002': 500,  # Mouse
    'PROD-003': 200,  # Keyboard
    'PROD-004': 150,  # Monitor
    'PROD-005': 300,  # Headphones
    'PROD-006': 250,  # Webcam
    'PROD-007': 75,   # Desk Chair
    'PROD-008': 1000, # USB Cable
}

# Track processed orders for idempotency
processed_orders = set()


def update_inventory(order):
    """
    Update inventory levels based on order items.
    In production, this would update a database with transactions.
    """
    order_id = order['orderId']
    items = order['items']
    
    # Collect all updates to apply atomically
    updates = []
    
    for item in items:
        product_id = item['productId']
        quantity = item['quantity']
        
        # Check if product exists
        if product_id not in inventory:
            logger.warning(f'⚠️  Unknown product: {product_id}')
            inventory[product_id] = 0  # Initialize
        
        # Check if sufficient stock
        current_stock = inventory[product_id]
        if current_stock < quantity:
            logger.warning(
                f'⚠️  Insufficient stock for {product_id}: '
                f'requested {quantity}, available {current_stock}'
            )
            # In production, might publish an event or alert
        
        updates.append((product_id, quantity, current_stock))
    
    # Apply all updates
    for product_id, quantity, old_stock in updates:
        inventory[product_id] = max(0, inventory[product_id] - quantity)
        new_stock = inventory[product_id]
        
        logger.info(
            f'📦 Updated {product_id}: {old_stock} → {new_stock} '
            f'(-{quantity} units)'
        )
        
        # Alert on low stock
        if new_stock < 10:
            logger.warning(
                f'🚨 LOW STOCK ALERT: {product_id} has only {new_stock} units left!'
            )


def print_inventory_status():
    """Print current inventory levels."""
    logger.info('=' * 60)
    logger.info('📦 INVENTORY STATUS')
    logger.info('=' * 60)
    
    for product_id, stock in sorted(inventory.items()):
        status = '🚨' if stock < 10 else '✅' if stock > 50 else '⚠️'
        logger.info(f'{status} {product_id}: {stock} units')
    
    logger.info('=' * 60)


def process_order(order):
    """Process an order event."""
    order_id = order['orderId']
    
    # Check for duplicate processing (idempotency)
    if order_id in processed_orders:
        logger.warning(f'⚠️  Order {order_id} already processed, skipping')
        return
    
    logger.info(f'📦 Processing order {order_id}')
    
    try:
        # Update inventory
        update_inventory(order)
        
        # Mark as processed
        processed_orders.add(order_id)
        
        # Every 5 orders, print inventory status
        if len(processed_orders) % 5 == 0:
            print_inventory_status()
        
        logger.info(f'✅ Order {order_id} inventory updated')
        
    except Exception as e:
        logger.error(f'❌ Failed to update inventory for order {order_id}: {e}')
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
    logger.info('🚀 Starting Inventory Service Consumer')
    
    # Print initial inventory
    print_inventory_status()
    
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
        # Print final inventory status
        print_inventory_status()
    finally:
        logger.info('Closing consumer...')
        consumer.close()
        logger.info('Consumer stopped')


if __name__ == '__main__':
    main()
