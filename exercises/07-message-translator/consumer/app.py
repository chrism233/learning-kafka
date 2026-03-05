#!/usr/bin/env python3
"""
Avro Order Consumer - Modern Service

Consumes orders in Avro format from orders-avro topic using Schema Registry.
Demonstrates automatic schema evolution and backward compatibility.
"""

from confluent_kafka.avro import AvroConsumer
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'my-cluster-kafka-bootstrap:9092'
SCHEMA_REGISTRY_URL = 'http://schema-registry:8081'
TOPIC = 'orders-avro'
CONSUMER_GROUP = 'avro-consumer-group'

class AvroOrderConsumer:
    """Consumer for Avro-encoded orders with Schema Registry integration."""
    
    def __init__(self):
        """Initialize Avro consumer."""
        self.consumer = self._create_consumer()
        self.messages_consumed = 0
        
    def _create_consumer(self):
        """Create Avro consumer with Schema Registry."""
        consumer_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'schema.registry.url': SCHEMA_REGISTRY_URL,
            'group.id': CONSUMER_GROUP,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'session.timeout.ms': 6000,
            'heartbeat.interval.ms': 3000
        }
        
        consumer = AvroConsumer(consumer_conf)
        consumer.subscribe([TOPIC])
        logger.info(f"✅ Subscribed to topic: {TOPIC}")
        logger.info(f"✅ Connected to Schema Registry at {SCHEMA_REGISTRY_URL}")
        return consumer
    
    def process_order(self, order):
        """
        Process an Avro order record.
        
        The schema registry automatically deserializes the message
        and provides it as a dictionary with proper types.
        
        Handles both schema v1 and v2 (backward compatible):
        - v1: 6 fields (order_id, customer_id, product_id, quantity, price, timestamp)
        - v2: 9 fields (adds customer_email, shipping_address, discount_code)
        """
        try:
            # Core fields (present in all versions)
            order_id = order['order_id']
            customer_id = order['customer_id']
            product_id = order['product_id']
            quantity = order['quantity']
            price = order['price']
            timestamp = order['timestamp']
            
            logger.info(
                f"📦 Order {order_id}: "
                f"Product={product_id}, Qty={quantity}, Price=${price:.2f}"
            )
            
            # Optional fields (only in v2 schema)
            # Schema Registry handles backward compatibility automatically
            if 'customer_email' in order and order['customer_email'] is not None:
                logger.info(f"   📧 Email: {order['customer_email']}")
            
            if 'shipping_address' in order and order['shipping_address'] is not None:
                logger.info(f"   📍 Address: {order['shipping_address']}")
            
            if 'discount_code' in order and order['discount_code'] is not None:
                logger.info(f"   🎫 Discount: {order['discount_code']}")
            
            # Business logic here
            # - Save to database
            # - Update inventory
            # - Send confirmation email
            # - Trigger fulfillment workflow
            
            self.messages_consumed += 1
            
        except KeyError as e:
            logger.error(f"❌ Missing field: {e}")
        except Exception as e:
            logger.error(f"❌ Error processing order: {e}")
    
    def consume_messages(self):
        """Main consumption loop."""
        logger.info("🚀 Starting Avro Order Consumer")
        logger.info(f"📥 Consuming from: {TOPIC}")
        logger.info(f"📊 Format: Avro (with Schema Registry)")
        logger.info(f"🔄 Consumer Group: {CONSUMER_GROUP}")
        logger.info("-" * 60)
        
        try:
            while True:
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    logger.error(f"❌ Consumer error: {msg.error()}")
                    continue
                
                # Schema Registry automatically deserializes the Avro message
                # and validates it against the schema
                order = msg.value()
                
                if order is not None:
                    self.process_order(order)
                    
        except KeyboardInterrupt:
            logger.info("\n⏹️  Shutting down consumer...")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Clean up resources."""
        logger.info(f"📊 Total messages consumed: {self.messages_consumed}")
        self.consumer.close()
        logger.info("👋 Consumer closed")

def main():
    """Main entry point."""
    logger.info("🎯 Avro Consumer - Schema Registry Enabled")
    
    # Wait for services to be ready
    import time
    logger.info("⏳ Waiting for Kafka and Schema Registry...")
    time.sleep(10)
    
    consumer = AvroOrderConsumer()
    consumer.consume_messages()

if __name__ == '__main__':
    main()
