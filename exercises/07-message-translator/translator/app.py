#!/usr/bin/env python3
"""
Message Translator - JSON to Avro Converter

Consumes JSON orders from orders-json topic, translates to Avro format
using Schema Registry, and produces to orders-avro topic.

This implements the Message Translator pattern:
- Decouples JSON producers from Avro consumers
- Centralizes schema management
- Enables schema evolution
"""

import json
import os
from confluent_kafka import Consumer, Producer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.avro.cached_schema_registry_client import CachedSchemaRegistryClient
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'my-cluster-kafka-bootstrap:9092'
SCHEMA_REGISTRY_URL = 'http://schema-registry:8081'
INPUT_TOPIC = 'orders-json'
OUTPUT_TOPIC = 'orders-avro'
CONSUMER_GROUP = 'message-translator-group'

# Avro schema for orders (version 1)
ORDER_SCHEMA = """{
  "type": "record",
  "name": "Order",
  "namespace": "com.example.orders",
  "doc": "Order record schema",
  "fields": [
    {"name": "order_id", "type": "string", "doc": "Unique order identifier"},
    {"name": "customer_id", "type": "string", "doc": "Customer identifier"},
    {"name": "product_id", "type": "string", "doc": "Product identifier"},
    {"name": "quantity", "type": "int", "doc": "Quantity ordered"},
    {"name": "price", "type": "float", "doc": "Total price"},
    {"name": "timestamp", "type": "long", "doc": "Order timestamp (milliseconds since epoch)"}
  ]
}"""

class MessageTranslator:
    """Translates JSON messages to Avro format."""
    
    def __init__(self):
        """Initialize consumer and Avro producer."""
        self.consumer = self._create_consumer()
        self.avro_producer = self._create_avro_producer()
        self.messages_translated = 0
        
    def _create_consumer(self):
        """Create Kafka consumer for JSON messages."""
        consumer_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': CONSUMER_GROUP,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit after successful translation
            'session.timeout.ms': 6000,
            'heartbeat.interval.ms': 3000
        }
        
        consumer = Consumer(consumer_conf)
        consumer.subscribe([INPUT_TOPIC])
        logger.info(f"✅ Subscribed to topic: {INPUT_TOPIC}")
        return consumer
    
    def _create_avro_producer(self):
        """Create Avro producer with Schema Registry."""
        producer_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'schema.registry.url': SCHEMA_REGISTRY_URL,
            'compression.type': 'snappy',
            'acks': 'all',
            'retries': 3
        }
        
        avro_producer = AvroProducer(
            producer_conf,
            default_key_schema=None,
            default_value_schema=ORDER_SCHEMA
        )
        logger.info(f"✅ Connected to Schema Registry at {SCHEMA_REGISTRY_URL}")
        return avro_producer
    
    def translate_message(self, json_data):
        """
        Translate JSON message to Avro format.
        
        Performs field mapping and type conversions:
        - Ensures all required fields are present
        - Converts types (e.g., float to int for quantity)
        - Can add computed fields or transformations
        """
        try:
            # Basic field mapping (1:1 in this case)
            avro_record = {
                'order_id': json_data['order_id'],
                'customer_id': json_data['customer_id'],
                'product_id': json_data['product_id'],
                'quantity': int(json_data['quantity']),
                'price': float(json_data['price']),
                'timestamp': int(json_data['timestamp'])
            }
            
            return avro_record
            
        except KeyError as e:
            logger.error(f"❌ Missing required field: {e}")
            raise
        except (ValueError, TypeError) as e:
            logger.error(f"❌ Type conversion error: {e}")
            raise
    
    def delivery_report(self, err, msg):
        """Callback for Avro producer delivery reports."""
        if err is not None:
            logger.error(f'❌ Message delivery failed: {err}')
        else:
            logger.debug(
                f'✅ Avro message delivered to {msg.topic()} '
                f'partition={msg.partition()} offset={msg.offset()}'
            )
    
    def process_messages(self):
        """Main processing loop."""
        logger.info("🔄 Starting message translation loop")
        logger.info(f"📥 Input:  {INPUT_TOPIC} (JSON)")
        logger.info(f"📤 Output: {OUTPUT_TOPIC} (Avro)")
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
                
                try:
                    # Decode JSON message
                    json_str = msg.value().decode('utf-8')
                    json_data = json.loads(json_str)
                    
                    logger.info(
                        f"📥 Received JSON: order_id={json_data['order_id']}"
                    )
                    
                    # Translate to Avro format
                    avro_record = self.translate_message(json_data)
                    
                    # Produce Avro message
                    self.avro_producer.produce(
                        topic=OUTPUT_TOPIC,
                        key=json_data['order_id'],
                        value=avro_record,
                        callback=self.delivery_report
                    )
                    
                    # Flush to ensure delivery
                    self.avro_producer.flush()
                    
                    self.messages_translated += 1
                    
                    logger.info(
                        f"📤 Translated to Avro: order_id={avro_record['order_id']} "
                        f"(Total: {self.messages_translated})"
                    )
                    
                    # Commit offset after successful translation
                    self.consumer.commit(asynchronous=False)
                    
                except json.JSONDecodeError as e:
                    logger.error(f"❌ Invalid JSON: {e}")
                    # In production, send to DLQ (Dead Letter Queue)
                    
                except Exception as e:
                    logger.error(f"❌ Translation error: {e}")
                    # In production, implement retry logic or DLQ
                    
        except KeyboardInterrupt:
            logger.info("\n⏹️  Shutting down translator...")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Clean up resources."""
        logger.info(f"📊 Total messages translated: {self.messages_translated}")
        self.consumer.close()
        logger.info("👋 Translator stopped")

def main():
    """Main entry point."""
    logger.info("🚀 Starting Message Translator (JSON → Avro)")
    
    # Wait for Schema Registry to be ready
    import time
    logger.info("⏳ Waiting for Schema Registry...")
    time.sleep(10)
    
    translator = MessageTranslator()
    translator.process_messages()

if __name__ == '__main__':
    main()
