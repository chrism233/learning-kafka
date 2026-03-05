import os
import json
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import random

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'orders-topic')

# Product catalog for demo
PRODUCTS = ['laptop', 'phone', 'tablet', 'monitor', 'keyboard', 'mouse', 'headphones']

def create_producer():
    """Create Kafka producer with JSON serialization"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        acks='all',  # Wait for all replicas
        retries=3
    )

def generate_order():
    """Generate a sample order event"""
    order_id = f"order-{random.randint(10000, 99999)}"
    return {
        'orderId': order_id,
        'customerId': f"cust-{random.randint(1, 1000):04d}",
        'product': random.choice(PRODUCTS),
        'quantity': random.randint(1, 5),
        'price': round(random.uniform(10.0, 1000.0), 2),
        'timestamp': datetime.utcnow().isoformat() + 'Z'
    }

def on_send_success(record_metadata):
    """Callback for successful send"""
    print(f"✓ Message sent to topic '{record_metadata.topic}' "
          f"partition {record_metadata.partition} "
          f"offset {record_metadata.offset}")

def on_send_error(excp):
    """Callback for failed send"""
    print(f"✗ Error sending message: {excp}")

def main():
    print(f"Starting Order Producer...")
    print(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC_NAME}")
    print("-" * 60)
    
    producer = create_producer()
    message_count = 0
    
    try:
        while True:
            # Generate order
            order = generate_order()
            order_id = order['orderId']
            
            print(f"\n[{message_count + 1}] Sending order: {order_id}")
            print(f"    Product: {order['product']}, Quantity: {order['quantity']}, Price: ${order['price']}")
            
            # Send message (using orderId as key for partitioning)
            future = producer.send(
                TOPIC_NAME,
                key=order_id,
                value=order
            )
            
            # Add callbacks
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)
            
            message_count += 1
            
            # Wait before sending next message
            time.sleep(5)
            
    except KeyboardInterrupt:
        print("\n\nShutting down producer...")
    except Exception as e:
        print(f"\n✗ Error: {e}")
    finally:
        producer.flush()
        producer.close()
        print(f"Producer stopped. Total messages sent: {message_count}")

if __name__ == '__main__':
    main()
