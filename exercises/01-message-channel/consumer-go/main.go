package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	kafka "github.com/segmentio/kafka-go"
)

// Configuration - same env vars as the Python version
var (
	bootstrapServers = getEnv("KAFKA_BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
	topicName        = getEnv("TOPIC_NAME", "orders-topic")
	groupID          = getEnv("GROUP_ID", "order-consumer-group")
)

// Order matches the producer's JSON structure
type Order struct {
	OrderID    string  `json:"orderId"`
	CustomerID string  `json:"customerId"`
	Product    string  `json:"product"`
	Quantity   int     `json:"quantity"`
	Price      float64 `json:"price"`
	Timestamp  string  `json:"timestamp"`
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}

func processOrder(order Order) {
	fmt.Println("============================================================")
	fmt.Println("📦 NEW ORDER RECEIVED")
	fmt.Println("============================================================")
	fmt.Printf("Order ID:    %s\n", order.OrderID)
	fmt.Printf("Customer:    %s\n", order.CustomerID)
	fmt.Printf("Product:     %s\n", order.Product)
	fmt.Printf("Quantity:    %d\n", order.Quantity)
	fmt.Printf("Price:       $%.2f\n", order.Price)
	fmt.Printf("Timestamp:   %s\n", order.Timestamp)
	fmt.Println("============================================================")
}

func main() {
	fmt.Println("Starting Order Consumer (Go)...")
	fmt.Printf("Kafka Bootstrap Servers: %s\n", bootstrapServers)
	fmt.Printf("Topic: %s\n", topicName)
	fmt.Printf("Consumer Group: %s\n", groupID)
	fmt.Println("------------------------------------------------------------")
	fmt.Println("Waiting for messages...")

	// Create a Kafka reader (consumer)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{bootstrapServers},
		Topic:    topicName,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6, // 10MB
	})
	defer reader.Close()

	// Handle graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n\nShutting down consumer...")
		cancel()
	}()

	messageCount := 0
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break // graceful shutdown
			}
			fmt.Printf("✗ Error reading message: %v\n", err)
			continue
		}

		messageCount++
		fmt.Printf("\n[Message #%d] partition=%d, offset=%d\n",
			messageCount, msg.Partition, msg.Offset)

		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			fmt.Printf("✗ Error unmarshalling message: %v\n", err)
			continue
		}

		processOrder(order)
	}

	fmt.Printf("Consumer stopped. Total messages processed: %d\n", messageCount)
}
