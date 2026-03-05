#!/bin/bash

# =============================================================================
# Module 00: Test Your Setup
# =============================================================================
# Run this script to verify your Kafka cluster is working correctly
#
# Usage: ./test-module-00.sh
# =============================================================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_step() {
    echo -e "${BLUE}==>${NC} $1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

PASSED=0
FAILED=0

test_check() {
    if [ $1 -eq 0 ]; then
        print_success "$2"
        ((PASSED++))
    else
        print_error "$2"
        ((FAILED++))
        if [ -n "$3" ]; then
            echo "  Fix: $3"
        fi
    fi
}

echo ""
echo "========================================================================"
echo "Module 00 Setup Test"
echo "========================================================================"
echo ""

# =============================================================================
# Test 1: Check Kubernetes
# =============================================================================

print_step "Test 1: Kubernetes cluster"

if kubectl cluster-info &> /dev/null; then
    test_check 0 "Kubernetes cluster is accessible"
else
    test_check 1 "Kubernetes cluster is not accessible" "Start Docker Desktop or run 'minikube start'"
fi

NODE_STATUS=$(kubectl get nodes -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || echo "")
if [ "$NODE_STATUS" == "True" ]; then
    test_check 0 "Kubernetes node is Ready"
else
    test_check 1 "Kubernetes node is not Ready" "Check 'kubectl get nodes'"
fi

# =============================================================================
# Test 2: Check Kafka Namespace
# =============================================================================

print_step "Test 2: Kafka namespace"

if kubectl get namespace kafka &> /dev/null; then
    test_check 0 "Namespace 'kafka' exists"
else
    test_check 1 "Namespace 'kafka' doesn't exist" "Run './setup-module-00.sh'"
fi

# =============================================================================
# Test 3: Check Strimzi Operator
# =============================================================================

print_step "Test 3: Strimzi operator"

if kubectl get deployment strimzi-cluster-operator -n kafka &> /dev/null; then
    test_check 0 "Strimzi operator is deployed"
    
    OPERATOR_READY=$(kubectl get deployment strimzi-cluster-operator -n kafka -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "0")
    if [ "$OPERATOR_READY" -ge 1 ]; then
        test_check 0 "Strimzi operator is ready"
    else
        test_check 1 "Strimzi operator is not ready" "Wait or check logs: kubectl logs -n kafka deployment/strimzi-cluster-operator"
    fi
else
    test_check 1 "Strimzi operator is not deployed" "Run './setup-module-00.sh'"
fi

# =============================================================================
# Test 4: Check Kafka Cluster
# =============================================================================

print_step "Test 4: Kafka cluster"

if kubectl get kafka my-cluster -n kafka &> /dev/null; then
    test_check 0 "Kafka resource 'my-cluster' exists"
    
    KAFKA_READY=$(kubectl get kafka my-cluster -n kafka -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || echo "False")
    if [ "$KAFKA_READY" == "True" ]; then
        test_check 0 "Kafka cluster is Ready"
    else
        test_check 1 "Kafka cluster is not Ready" "Wait or check: kubectl describe kafka my-cluster -n kafka"
    fi
else
    test_check 1 "Kafka cluster doesn't exist" "Run './setup-module-00.sh'"
fi

# =============================================================================
# Test 5: Check Kafka Pods
# =============================================================================

print_step "Test 5: Kafka pods"

KAFKA_PODS=$(kubectl get pods -n kafka -l strimzi.io/name=my-cluster-kafka-pool --no-headers 2>/dev/null | wc -l || echo "0")
if [ "$KAFKA_PODS" -eq 3 ]; then
    test_check 0 "3 Kafka broker pods exist"
else
    test_check 1 "Expected 3 Kafka broker pods, found $KAFKA_PODS" "Check 'kubectl get pods -n kafka'"
fi

RUNNING_PODS=$(kubectl get pods -n kafka -l strimzi.io/name=my-cluster-kafka-pool --no-headers 2>/dev/null | grep -c "Running" || echo "0")
if [ "$RUNNING_PODS" -eq 3 ]; then
    test_check 0 "All 3 Kafka broker pods are Running"
else
    test_check 1 "Only $RUNNING_PODS/3 Kafka broker pods are Running" "Check 'kubectl describe pod <pod-name> -n kafka'"
fi

# =============================================================================
# Test 6: Check Entity Operator
# =============================================================================

print_step "Test 6: Entity operator"

if kubectl get deployment my-cluster-entity-operator -n kafka &> /dev/null; then
    test_check 0 "Entity operator deployment exists"
    
    ENTITY_READY=$(kubectl get deployment my-cluster-entity-operator -n kafka -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "0")
    if [ "$ENTITY_READY" -ge 1 ]; then
        test_check 0 "Entity operator is ready"
    else
        test_check 1 "Entity operator is not ready" "Check 'kubectl get pods -n kafka'"
    fi
else
    test_check 1 "Entity operator doesn't exist" "Check Kafka cluster configuration"
fi

# =============================================================================
# Test 7: Check Services
# =============================================================================

print_step "Test 7: Kafka services"

if kubectl get service my-cluster-kafka-bootstrap -n kafka &> /dev/null; then
    test_check 0 "Kafka bootstrap service exists"
    
    BOOTSTRAP_ENDPOINT=$(kubectl get service my-cluster-kafka-bootstrap -n kafka -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}' 2>/dev/null || echo "")
    if [ -n "$BOOTSTRAP_ENDPOINT" ]; then
        test_check 0 "Bootstrap service has endpoint: $BOOTSTRAP_ENDPOINT"
    else
        test_check 1 "Bootstrap service has no endpoint"
    fi
else
    test_check 1 "Kafka bootstrap service doesn't exist" "Check Kafka cluster status"
fi

# =============================================================================
# Test 8: Check CRDs
# =============================================================================

print_step "Test 8: Custom Resource Definitions"

if kubectl get crd kafkas.kafka.strimzi.io &> /dev/null; then
    test_check 0 "Kafka CRD is installed"
else
    test_check 1 "Kafka CRD is not installed" "Reinstall Strimzi operator"
fi

if kubectl get crd kafkatopics.kafka.strimzi.io &> /dev/null; then
    test_check 0 "KafkaTopic CRD is installed"
else
    test_check 1 "KafkaTopic CRD is not installed" "Reinstall Strimzi operator"
fi

# =============================================================================
# Test 9: Test Topic Creation
# =============================================================================

print_step "Test 9: Topic creation"

TEST_TOPIC="test-module-00-$(date +%s)"

# Create test topic
cat <<EOF | kubectl apply -f - &> /dev/null
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: $TEST_TOPIC
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 1
  replicas: 1
EOF

sleep 5

if kubectl get kafkatopic $TEST_TOPIC -n kafka &> /dev/null; then
    test_check 0 "Can create KafkaTopic"
    
    # Clean up test topic
    kubectl delete kafkatopic $TEST_TOPIC -n kafka &> /dev/null
else
    test_check 1 "Cannot create KafkaTopic" "Check entity operator logs"
fi

# =============================================================================
# Test 10: Test Producer/Consumer (Optional)
# =============================================================================

print_step "Test 10: Producer/Consumer connectivity (optional)"

# Check if hello-world topic exists
if kubectl get kafkatopic hello-world -n kafka &> /dev/null; then
    test_check 0 "Test topic 'hello-world' exists"
    
    # Try sending a test message
    TEST_MESSAGE="test-$(date +%s)"
    
    # Send message
    if echo "$TEST_MESSAGE" | kubectl -n kafka run kafka-producer-test --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -i -- \
        bin/kafka-console-producer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic hello-world &> /dev/null; then
        test_check 0 "Can send messages to Kafka"
        
        # Read message back
        RECEIVED=$(kubectl -n kafka run kafka-consumer-test --image=quay.io/strimzi/kafka:0.50.1-kafka-4.1.1 --rm=true --restart=Never -- \
            bin/kafka-console-consumer.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --topic hello-world --from-beginning --max-messages 1 --timeout-ms 10000 2>/dev/null | tail -1 || echo "")
        
        if [[ "$RECEIVED" == *"$TEST_MESSAGE"* ]]; then
            test_check 0 "Can receive messages from Kafka"
        else
            test_check 1 "Cannot receive messages from Kafka" "Check broker logs"
        fi
    else
        test_check 1 "Cannot send messages to Kafka" "Check bootstrap service and brokers"
    fi
else
    print_warning "Test topic 'hello-world' doesn't exist (optional test skipped)"
    echo "           Create it with: kubectl apply -f ../kafka-cluster.yaml"
fi

# =============================================================================
# Summary
# =============================================================================

echo ""
echo "========================================================================"
echo "Test Results"
echo "========================================================================"
echo -e "${GREEN}Passed:${NC} $PASSED"
echo -e "${RED}Failed:${NC} $FAILED"
echo ""

if [ $FAILED -eq 0 ]; then
    echo "========================================================================"
    print_success "All tests passed! Your Kafka cluster is ready."
    echo "========================================================================"
    echo ""
    echo "You can now:"
    echo "  • Proceed to Module 01"
    echo "  • Explore with: kubectl get all -n kafka"
    echo "  • Test manually with console producer/consumer (see README.md)"
    echo ""
    exit 0
else
    echo "========================================================================"
    print_error "Some tests failed. Please review the errors above."
    echo "========================================================================"
    echo ""
    echo "Common fixes:"
    echo "  • Wait longer for pods to start: kubectl get pods -n kafka -w"
    echo "  • Check operator logs: kubectl logs -n kafka deployment/strimzi-cluster-operator"
    echo "  • Restart setup: ./teardown-module-00.sh && ./setup-module-00.sh"
    echo ""
    exit 1
fi
