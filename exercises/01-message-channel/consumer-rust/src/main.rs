use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use serde::Deserialize;
use std::env;

// Order matches the producer's JSON structure
#[derive(Deserialize, Debug)]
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

fn process_order(order: &Order) {
    println!("============================================================");
    println!("📦 NEW ORDER RECEIVED");
    println!("============================================================");
    println!("Order ID:    {}", order.order_id);
    println!("Customer:    {}", order.customer_id);
    println!("Product:     {}", order.product);
    println!("Quantity:    {}", order.quantity);
    println!("Price:       ${:.2}", order.price);
    println!("Timestamp:   {}", order.timestamp);
    println!("============================================================");
}

#[tokio::main]
async fn main() {
    let bootstrap_servers = get_env(
        "KAFKA_BOOTSTRAP_SERVERS",
        "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092",
    );
    let topic_name = get_env("TOPIC_NAME", "orders-topic");
    let group_id = get_env("GROUP_ID", "order-consumer-group");

    println!("Starting Order Consumer (Rust)...");
    println!("Kafka Bootstrap Servers: {}", bootstrap_servers);
    println!("Topic: {}", topic_name);
    println!("Consumer Group: {}", group_id);
    println!("------------------------------------------------------------");
    println!("Waiting for messages...");

    // Create a Kafka consumer
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("group.id", &group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "true")
        .create()
        .expect("Failed to create consumer");

    consumer
        .subscribe(&[&topic_name])
        .expect("Failed to subscribe to topic");

    let mut message_count: u64 = 0;

    // Consume messages in a loop
    loop {
        match consumer.recv().await {
            Ok(msg) => {
                message_count += 1;

                println!(
                    "\n[Message #{}] partition={}, offset={}",
                    message_count,
                    msg.partition(),
                    msg.offset()
                );

                if let Some(payload) = msg.payload() {
                    match serde_json::from_slice::<Order>(payload) {
                        Ok(order) => process_order(&order),
                        Err(e) => println!("✗ Error deserializing message: {}", e),
                    }
                }

                if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                    println!("✗ Error committing offset: {}", e);
                }
            }
            Err(e) => {
                println!("✗ Error receiving message: {}", e);
            }
        }
    }
}
