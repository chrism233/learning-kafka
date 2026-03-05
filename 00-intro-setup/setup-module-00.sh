#!/bin/bash

# =============================================================================
# Module 00: Automated Setup Script
# =============================================================================
# This script automates the setup process from Module 00.
# Use this after you've understood the manual steps!
#
# Usage: ./setup-module-00.sh
# =============================================================================

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Helper functions
print_step() {
    echo -e "${BLUE}==>${NC} $1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}!${NC} $1"
}

# =============================================================================
# Step 1: Check Prerequisites
# =============================================================================

print_step "Checking prerequisites..."

# Check Docker
if ! command -v docker &> /dev/null; then
    print_error "Docker not found. Please install Docker first."
    echo "Visit: https://docs.docker.com/get-docker/"
    exit 1
fi
print_success "Docker is installed"

# Check kubectl
if ! command -v kubectl &> /dev/null; then
    print_error "kubectl not found. Please install kubectl first."
    echo "Visit: https://kubernetes.io/docs/tasks/tools/"
    exit 1
fi
print_success "kubectl is installed"

# Check Kubernetes cluster
if ! kubectl cluster-info &> /dev/null; then
    print_error "Kubernetes cluster not accessible."
    echo "Please start Docker Desktop with Kubernetes enabled, or run 'minikube start'"
    exit 1
fi
print_success "Kubernetes cluster is running"

# Check node status
NODE_STATUS=$(kubectl get nodes -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}')
if [ "$NODE_STATUS" != "True" ]; then
    print_error "Kubernetes node is not ready"
    kubectl get nodes
    exit 1
fi
print_success "Kubernetes node is ready"

# =============================================================================
# Step 2: Create Namespace
# =============================================================================

print_step "Creating kafka namespace..."

if kubectl get namespace kafka &> /dev/null; then
    print_warning "Namespace 'kafka' already exists"
else
    kubectl create namespace kafka
    print_success "Namespace 'kafka' created"
fi

# =============================================================================
# Step 3: Install Strimzi Operator
# =============================================================================

print_step "Installing Strimzi Kafka operator..."

# Check if operator already installed
if kubectl get deployment strimzi-cluster-operator -n kafka &> /dev/null; then
    print_warning "Strimzi operator already installed"
else
    kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
    print_success "Strimzi operator installed"
fi

print_step "Waiting for Strimzi operator to be ready (max 5 minutes)..."
if kubectl wait --for=condition=ready pod -l name=strimzi-cluster-operator -n kafka --timeout=300s; then
    print_success "Strimzi operator is ready"
else
    print_error "Strimzi operator failed to start. Check logs:"
    echo "kubectl logs -n kafka deployment/strimzi-cluster-operator"
    exit 1
fi

# =============================================================================
# Step 4: Deploy Kafka Cluster
# =============================================================================

print_step "Deploying Kafka cluster..."

# Check if kafka-cluster.yaml exists
if [ ! -f "../kafka-cluster.yaml" ]; then
    print_error "kafka-cluster.yaml not found in parent directory"
    exit 1
fi

# Check if cluster already exists
if kubectl get kafka my-cluster -n kafka &> /dev/null; then
    print_warning "Kafka cluster 'my-cluster' already exists"
    read -p "Delete and recreate? (y/N): " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        print_step "Deleting existing Kafka cluster..."
        kubectl delete kafka my-cluster -n kafka
        kubectl delete kafkanodepool kafka-pool -n kafka
        sleep 5
    else
        print_warning "Skipping cluster creation"
        exit 0
    fi
fi

kubectl apply -f ../kafka-cluster.yaml
print_success "Kafka cluster deployment initiated"

print_step "Waiting for Kafka cluster to be ready (max 10 minutes)..."
print_warning "This takes 2-5 minutes typically. Watch pods with: kubectl get pods -n kafka -w"

if kubectl wait kafka/my-cluster --for=condition=Ready --timeout=600s -n kafka; then
    print_success "Kafka cluster is ready!"
else
    print_error "Kafka cluster failed to start. Check status:"
    echo "kubectl describe kafka my-cluster -n kafka"
    echo "kubectl get pods -n kafka"
    exit 1
fi

# =============================================================================
# Step 5: Verify Installation
# =============================================================================

print_step "Verifying installation..."

echo ""
echo "Kafka Cluster Status:"
kubectl get kafka -n kafka

echo ""
echo "Pods:"
kubectl get pods -n kafka

echo ""
echo "KafkaTopic CRD available:"
kubectl explain kafkatopic &> /dev/null && print_success "Yes" || print_error "No"

# =============================================================================
# Step 6: Create Test Topic
# =============================================================================

print_step "Creating test topic 'hello-world'..."

cat <<EOF | kubectl apply -f -
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: hello-world
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 3
  replicas: 2
  config:
    retention.ms: 3600000
EOF

sleep 2
print_success "Test topic created"

echo ""
echo "Topics:"
kubectl get kafkatopic -n kafka

# =============================================================================
# Summary
# =============================================================================

echo ""
echo "========================================================================"
print_success "Setup Complete!"
echo "========================================================================"
echo ""
echo "Your Kafka cluster is ready with:"
echo "  • Namespace: kafka"
echo "  • Brokers: 3 (my-cluster-kafka-pool-0, 1, 2)"
echo "  • Operator: strimzi-cluster-operator"
echo "  • Test topic: hello-world (3 partitions, 2 replicas)"
echo ""
echo "Next steps:"
echo ""
echo "1. Test with console producer/consumer:"
echo "   # Terminal 1 (Consumer):"
echo "   kubectl -n kafka run kafka-consumer -ti --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -- \\"
echo "     bin/kafka-console-consumer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic hello-world --from-beginning"
echo ""
echo "   # Terminal 2 (Producer):"
echo "   kubectl -n kafka run kafka-producer -ti --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -- \\"
echo "     bin/kafka-console-producer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic hello-world"
echo ""
echo "2. Proceed to Module 01:"
echo "   cd ../exercises/01-message-channel"
echo ""
echo "Useful commands:"
echo "  • View Kafka status:  kubectl get kafka -n kafka"
echo "  • View all pods:      kubectl get pods -n kafka"
echo "  • View topics:        kubectl get kafkatopic -n kafka"
echo "  • Operator logs:      kubectl logs -n kafka deployment/strimzi-cluster-operator"
echo "  • Cleanup:            ./teardown-module-00.sh"
echo ""
echo "========================================================================"
