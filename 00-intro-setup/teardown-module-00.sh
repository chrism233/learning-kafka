#!/bin/bash

# =============================================================================
# Module 00: Teardown Script
# =============================================================================
# Use this to clean up all resources created in Module 00
#
# Usage: ./teardown-module-00.sh
#
# WARNING: This will delete:
#   - All Kafka clusters in the 'kafka' namespace
#   - The entire 'kafka' namespace
#   - You'll need to re-run setup to continue the course
# =============================================================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

print_step() {
    echo -e "${GREEN}==>${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}!${NC} $1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

# Confirmation
echo ""
print_warning "This will DELETE all Kafka resources in the 'kafka' namespace"
echo "This includes:"
echo "  • Kafka cluster (my-cluster)"
echo "  • All topics"
echo "  • Strimzi operator"
echo "  • kafka namespace"
echo ""
read -p "Are you sure? (type 'yes' to confirm): " -r
echo

if [[ ! $REPLY == "yes" ]]; then
    echo "Cancelled."
    exit 0
fi

# Check if namespace exists
if ! kubectl get namespace kafka &> /dev/null; then
    print_warning "Namespace 'kafka' doesn't exist. Nothing to clean up."
    exit 0
fi

# Delete Kafka cluster first (graceful shutdown)
print_step "Deleting Kafka cluster..."
if kubectl get kafka my-cluster -n kafka &> /dev/null; then
    kubectl delete kafka my-cluster -n kafka --timeout=60s
    print_success "Kafka cluster deleted"
else
    print_warning "Kafka cluster not found"
fi

# Delete KafkaNodePool
if kubectl get kafkanodepool kafka-pool -n kafka &> /dev/null; then
    kubectl delete kafkanodepool kafka-pool -n kafka --timeout=60s
    print_success "KafkaNodePool deleted"
fi

# Delete namespace (this removes everything else)
print_step "Deleting kafka namespace..."
kubectl delete namespace kafka --timeout=120s
print_success "Namespace deleted"

# Verify cleanup
print_step "Verifying cleanup..."
if kubectl get namespace kafka &> /dev/null; then
    print_warning "Namespace still exists (may be terminating)"
else
    print_success "All resources cleaned up"
fi

echo ""
echo "========================================================================"
print_success "Teardown Complete!"
echo "========================================================================"
echo ""
echo "All Kafka resources have been removed."
echo ""
echo "To start fresh:"
echo "  ./setup-module-00.sh"
echo ""
