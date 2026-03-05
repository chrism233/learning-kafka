package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// Configuration - same env vars as the Python version
var (
	bootstrapServers = getEnv("KAFKA_BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
	topicName        = getEnv("TOPIC_NAME", "orders-topic")
)

// Product catalog (same as Python version)
var products = []string{"laptop", "phone", "tablet", "monitor", "keyboard", "mouse", "headphones"}

// Order represents a Kafka order event (matches the Python JSON structure)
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

func generateOrder() Order {
	return Order{
		OrderID:    fmt.Sprintf("order-%d", rand.Intn(90000)+10000),
		CustomerID: fmt.Sprintf("cust-%04d", rand.Intn(1000)+1),
		Product:    products[rand.Intn(len(products))],
		Quantity:   rand.Intn(5) + 1,
		Price:      float64(int(rand.Float64()*99000+1000)) / 100.0,
		Timestamp:  time.Now().UTC().Format(time.RFC3339),
	}
}

func main() {
	fmt.Println("Starting Order Producer (Go)...")
	fmt.Printf("Kafka Bootstrap Servers: %s\n", bootstrapServers)
	fmt.Printf("Topic: %s\n", topicName)
	fmt.Println("------------------------------------------------------------")

	// Create a Kafka writer (producer)
	writer := &kafka.Writer{
		Addr:         kafka.TCP(bootstrapServers),
		Topic:        topicName,
		Balancer:     &kafka.Hash{}, // Partition by key (like Python's default)
		RequiredAcks: kafka.RequireAll,
		MaxAttempts:  3,
	}
	defer writer.Close()

	// Handle graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n\nShutting down producer...")
		cancel()
	}()

	messageCount := 0
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Producer stopped. Total messages sent: %d\n", messageCount)
			return
		default:
		}

		order := generateOrder()

		value, err := json.Marshal(order)
		if err != nil {
			fmt.Printf("✗ Error marshalling order: %v\n", err)
			continue
		}

		messageCount++
		fmt.Printf("\n[%d] Sending order: %s\n", messageCount, order.OrderID)
		fmt.Printf("    Product: %s, Quantity: %d, Price: $%.2f\n",
			order.Product, order.Quantity, order.Price)

		err = writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(order.OrderID),
			Value: value,
		})
		if err != nil {
			fmt.Printf("✗ Error sending message: %v\n", err)
		} else {
			fmt.Printf("✓ Message sent to topic '%s'\n", topicName)
		}

		time.Sleep(5 * time.Second)
	}
}
