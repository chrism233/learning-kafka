#!/bin/bash

# Exercise 01: Message Channel Test Script

set -e

echo "=========================================="
echo "Exercise 01: Message Channel"
echo "=========================================="
echo ""

# Check if we're using minikube or kind
if command -v minikube &> /dev/null && minikube status &> /dev/null; then
    echo "✓ Using minikube"
    eval $(minikube docker-env)
elif command -v kind &> /dev/null; then
    echo "✓ Using kind"
else
    echo "⚠ Using Docker Desktop or other Kubernetes"
fi

echo ""
echo "Step 1: Creating namespace..."
echo "-----------------------------------"
kubectl apply -f k8s/00-namespace.yaml
echo "✓ Namespace created"
echo ""

echo "Step 2: Building Docker images..."
echo "-----------------------------------"

# Build producer image
echo "Building producer image..."
docker build -t order-producer:latest producer/

# Build consumer image
echo "Building consumer image..."
docker build -t order-consumer:latest consumer/

echo "✓ Images built successfully"
echo ""

echo "Step 3: Creating Kafka topic..."
echo "-----------------------------------"
kubectl apply -f k8s/01-topic.yaml
echo "✓ Topic created"
echo ""

echo "Waiting for topic to be ready..."
sleep 5
echo ""

echo "Step 4: Deploying producer..."
echo "-----------------------------------"
kubectl apply -f k8s/02-producer.yaml
echo "✓ Producer deployed"
echo ""

echo "Step 5: Deploying consumer..."
echo "-----------------------------------"
kubectl apply -f k8s/03-consumer.yaml
echo "✓ Consumer deployed"
echo ""

echo "Step 6: Waiting for pods to be ready..."
echo "-----------------------------------"
kubectl wait --for=condition=ready pod -l app=order-producer -n kafka-exercises --timeout=60s
kubectl wait --for=condition=ready pod -l app=order-consumer -n kafka-exercises --timeout=60s
echo "✓ All pods ready"
echo ""

echo "=========================================="
echo "✓ Deployment Complete!"
echo "=========================================="
echo ""
echo "View producer logs:"
echo "  kubectl logs -f deployment/order-producer -n kafka-exercises"
echo ""
echo "View consumer logs:"
echo "  kubectl logs -f deployment/order-consumer -n kafka-exercises"
echo ""
echo "Verify topic:"
echo "  kubectl get kafkatopic orders-topic -n kafka-exercises"
echo ""
echo "Clean up:"
echo "  kubectl delete -f k8s/"
echo ""
