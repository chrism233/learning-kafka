use chrono::Utc;
use rand::Rng;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::Serialize;
use std::env;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

// Same product catalog as the Python version
const PRODUCTS: &[&str] = &[
    "laptop", "phone", "tablet", "monitor", "keyboard", "mouse", "headphones",
];

// Order matches the Python/Go JSON structure exactly
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Order {
    order_id: String,
    customer_id: String,
    product: String,
    quantity: u32,
    price: f64,
    timestamp: String,
}

fn get_env(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn generate_order() -> Order {
    let mut rng = rand::thread_rng();
    Order {
        order_id: format!("order-{}", rng.gen_range(10000..99999)),
        customer_id: format!("cust-{:04}", rng.gen_range(1..=1000)),
        product: PRODUCTS[rng.gen_range(0..PRODUCTS.len())].to_string(),
        quantity: rng.gen_range(1..=5),
        price: (rng.gen_range(1000..=100000) as f64) / 100.0,
        timestamp: Utc::now().to_rfc3339(),
    }
}

#[tokio::main]
async fn main() {
    let bootstrap_servers = get_env(
        "KAFKA_BOOTSTRAP_SERVERS",
        "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092",
    );
    let topic_name = get_env("TOPIC_NAME", "orders-topic");

    println!("Starting Order Producer (Rust)...");
    println!("Kafka Bootstrap Servers: {}", bootstrap_servers);
    println!("Topic: {}", topic_name);
    println!("------------------------------------------------------------");

    // Create a Kafka producer
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("message.timeout.ms", "5000")
        .set("acks", "all")
        .set("retries", "3")
        .create()
        .expect("Failed to create producer");

    // Graceful shutdown via Ctrl+C
    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || {
        println!("\n\nShutting down producer...");
        r.store(false, Ordering::SeqCst);
    })
    .expect("Error setting Ctrl+C handler");

    let mut message_count: u64 = 0;

    while running.load(Ordering::SeqCst) {
        let order = generate_order();
        let value = serde_json::to_string(&order).expect("Failed to serialize order");

        message_count += 1;
        println!(
            "\n[{}] Sending order: {}",
            message_count, order.order_id
        );
        println!(
            "    Product: {}, Quantity: {}, Price: ${:.2}",
            order.product, order.quantity, order.price
        );

        // Send message with order_id as key (for partitioning)
        let record = FutureRecord::to(&topic_name)
            .key(&order.order_id)
            .payload(&value);

        match producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                println!(
                    "✓ Message sent to topic '{}' partition {} offset {}",
                    topic_name, partition, offset
                );
            }
            Err((err, _)) => {
                println!("✗ Error sending message: {}", err);
            }
        }

        tokio::time::sleep(Duration::from_secs(5)).await;
    }

    println!(
        "Producer stopped. Total messages sent: {}",
        message_count
    );
}
