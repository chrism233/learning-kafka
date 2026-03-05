#!/usr/bin/env python3
"""
Email Service Consumer
Receives order events and sends confirmation emails to customers.
"""

import json
import time
import logging
import os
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
GROUP_ID = os.getenv('GROUP_ID', 'email-service-group')

# Track processed orders for idempotency
processed_orders = set()


def send_email(order):
    """
    Simulate sending an order confirmation email.
    In production, this would integrate with SendGrid, SES, etc.
    """
    customer_id = order['customerId']
    order_id = order['orderId']
    amount = order['amount']
    item_count = len(order['items'])
    
    # Simulate email generation
    email_body = f"""
    Dear Customer {customer_id},
    
    Thank you for your order!
    
    Order Details:
    - Order ID: {order_id}
    - Total Amount: ${amount:.2f}
    - Items: {item_count}
    
    Items Ordered:
    """
    
    for item in order['items']:
        email_body += f"\n    - {item['productName']} x {item['quantity']} = ${item['subtotal']:.2f}"
    
    email_body += f"""
    
    Your order is being processed and you will receive a shipping notification soon.
    
    Thank you for your business!
    
    Best regards,
    The E-Commerce Team
    """
    
    # Simulate sending (in production, call email API here)
    logger.info(f'📧 Email sent to {customer_id}')
    logger.debug(f'Email content:\n{email_body}')
    
    # Simulate network delay
    time.sleep(0.1)


def process_order(order):
    """Process an order event."""
    order_id = order['orderId']
    
    # Check for duplicate processing (idempotency)
    if order_id in processed_orders:
        logger.warning(f'⚠️  Order {order_id} already processed, skipping')
        return
    
    logger.info(f'📨 Processing order {order_id} for customer {order["customerId"]}')
    
    try:
        # Send confirmation email
        send_email(order)
        
        # Mark as processed
        processed_orders.add(order_id)
        
        logger.info(f'✅ Order {order_id} processed successfully')
        
    except Exception as e:
        logger.error(f'❌ Failed to process order {order_id}: {e}')
        raise


def create_consumer():
    """Create and configure Kafka consumer."""
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            # Deserialize messages
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            # Consumer configurations
            auto_offset_reset='earliest',  # Start from beginning if no offset
            enable_auto_commit=False,  # Manual commit for reliability
            # Consumer session timeout
            session_timeout_ms=30000,
            # Fetch configurations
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
    logger.info('🚀 Starting Email Service Consumer')
    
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
                # Don't commit offset on error - message will be reprocessed
                # In production, might want dead letter queue instead
                
    except KeyboardInterrupt:
        logger.info('Shutdown requested')
    finally:
        logger.info('Closing consumer...')
        consumer.close()
        logger.info('Consumer stopped')


if __name__ == '__main__':
    main()
