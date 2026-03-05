import os
import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'orders-topic')
GROUP_ID = os.getenv('GROUP_ID', 'order-consumer-group')

def create_consumer():
    """Create Kafka consumer"""
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset='earliest',  # Start from beginning if no offset
        enable_auto_commit=True,
        auto_commit_interval_ms=1000,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None
    )

def process_order(order):
    """Process the received order"""
    print(f"\n{'='*60}")
    print(f"📦 NEW ORDER RECEIVED")
    print(f"{'='*60}")
    print(f"Order ID:    {order['orderId']}")
    print(f"Customer:    {order['customerId']}")
    print(f"Product:     {order['product']}")
    print(f"Quantity:    {order['quantity']}")
    print(f"Price:       ${order['price']}")
    print(f"Timestamp:   {order['timestamp']}")
    print(f"{'='*60}")

def main():
    print(f"Starting Order Consumer...")
    print(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC_NAME}")
    print(f"Consumer Group: {GROUP_ID}")
    print("-" * 60)
    print("Waiting for messages...\n")
    
    consumer = create_consumer()
    message_count = 0
    
    try:
        for message in consumer:
            message_count += 1
            
            # Extract message details
            order = message.value
            partition = message.partition
            offset = message.offset
            
            # Log metadata
            print(f"[Message #{message_count}] partition={partition}, offset={offset}")
            
            # Process the order
            process_order(order)
            
    except KeyboardInterrupt:
        print("\n\nShutting down consumer...")
    except Exception as e:
        print(f"\n✗ Error: {e}")
    finally:
        consumer.close()
        print(f"Consumer stopped. Total messages processed: {message_count}")

if __name__ == '__main__':
    main()
