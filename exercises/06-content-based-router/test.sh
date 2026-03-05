#!/bin/bash
# Content-Based Router Pattern - Test Script

set -e

CYAN='\033[0;36m'
YELLOW='\033[1;33m'
GREEN='\033[0;32m'
RED='\033[0;31m'
MAGENTA='\033[0;35m'
NC='\033[0m'

echo -e "${CYAN}🔀 Content-Based Router Pattern - Exercise 06${NC}"
echo -e "${CYAN}============================================${NC}"
echo ""

EXERCISE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$EXERCISE_DIR"

build_images() {
    echo -e "${YELLOW}🏗️  Building Docker images...${NC}"
    
    echo -e "${GREEN}Building smart order router...${NC}"
    docker build -t cbr-producer:latest ./producer
    
    echo -e "${GREEN}Building premium service...${NC}"
    docker build -t cbr-premium-consumer:latest ./consumers/premium-service
    
    echo -e "${GREEN}Building basic service...${NC}"
    docker build -t cbr-basic-consumer:latest ./consumers/basic-service
    
    echo -e "${GREEN}Building fraud service...${NC}"
    docker build -t cbr-fraud-consumer:latest ./consumers/fraud-service
    
    echo -e "${GREEN}Building regional service...${NC}"
    docker build -t cbr-regional-consumer:latest ./consumers/regional-service
    
    echo -e "${GREEN}✅ All images built${NC}"
    echo ""
}

deploy_resources() {
    echo -e "${YELLOW}🚀 Deploying to Kubernetes...${NC}"
    
    echo -e "${GREEN}Creating topics...${NC}"
    kubectl apply -f k8s/01-topics.yaml
    
    echo -e "${GREEN}Waiting for topics to be ready...${NC}"
    sleep 5
    
    echo -e "${GREEN}Deploying producer...${NC}"
    kubectl apply -f k8s/02-producer.yaml
    
    echo -e "${GREEN}Deploying consumers...${NC}"
    kubectl apply -f k8s/03-consumers.yaml
    
    echo -e "${GREEN}✅ All resources deployed${NC}"
    echo ""
}

show_status() {
    echo -e "${YELLOW}📊 Deployment Status${NC}"
    echo -e "${YELLOW}===================${NC}"
    
    echo -e "\n${CYAN}Topics:${NC}"
    kubectl get kafkatopics | grep -E "(NAME|premium-orders|basic-orders|high-value-orders|us-orders)"
    
    echo -e "\n${CYAN}Deployments:${NC}"
    kubectl get deployments | grep -E "(NAME|smart-order-router|premium-service|basic-service|fraud-service|regional-service)"
    
    echo -e "\n${CYAN}Pods:${NC}"
    kubectl get pods | grep -E "(NAME|smart-order-router|premium-service|basic-service|fraud-service|regional-service)"
    
    echo ""
}

show_producer_logs() {
    echo -e "${YELLOW}📝 Producer Logs (routing decisions)${NC}"
    POD=$(kubectl get pods -l app=smart-order-router -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -n "$POD" ]; then
        kubectl logs "$POD" --tail=30
    else
        echo -e "${RED}Producer pod not found${NC}"
    fi
    echo ""
}

show_consumer_logs() {
    local service=$1
    echo -e "${YELLOW}📝 $service Logs${NC}"
    POD=$(kubectl get pods -l app="$service" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -n "$POD" ]; then
        kubectl logs "$POD" --tail=20
    else
        echo -e "${RED}$service pod not found${NC}"
    fi
    echo ""
}

show_all_logs() {
    show_producer_logs
    show_consumer_logs "premium-service"
    show_consumer_logs "basic-service"
    show_consumer_logs "fraud-service"
    show_consumer_logs "regional-service"
}

show_topic_stats() {
    echo -e "${YELLOW}📊 Topic Statistics${NC}"
    echo -e "${YELLOW}==================${NC}"
    
    KAFKA_POD=$(kubectl get pods -l app.kubernetes.io/name=kafka -o jsonpath='{.items[0].metadata.name}')
    
    topics=("premium-orders" "basic-orders" "high-value-orders" "us-orders")
    
    for topic in "${topics[@]}"; do
        echo -e "\n${CYAN}$topic:${NC}"
        kubectl exec "$KAFKA_POD" -- bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
            --broker-list localhost:9092 \
            --topic "$topic" | while read line; do
                partition=$(echo "$line" | cut -d: -f2)
                offset=$(echo "$line" | cut -d: -f3)
                echo -e "  ${GREEN}Partition $partition: $offset messages${NC}"
            done
    done
    echo ""
}

compare_patterns() {
    echo -e "${YELLOW}📚 Pattern Comparison: Message Filter vs Content-Based Router${NC}"
    echo -e "${YELLOW}==============================================================${NC}"
    echo ""
    echo -e "${CYAN}Exercise 05 (Message Filter):${NC}"
    echo -e "  ${RED}❌ All services receive ALL messages${NC}"
    echo -e "  ${RED}❌ Filtering happens at consumer (wasted bandwidth)${NC}"
    echo -e "  ${RED}❌ Complex consumer logic${NC}"
    echo ""
    echo -e "${CYAN}Exercise 06 (Content-Based Router):${NC}"
    echo -e "  ${GREEN}✅ Services receive only relevant messages${NC}"
    echo -e "  ${GREEN}✅ Routing happens at producer (efficient)${NC}"
    echo -e "  ${GREEN}✅ Simple consumer logic${NC}"
    echo ""
    echo -e "${MAGENTA}This is the Kafka way! 🎯${NC}"
    echo ""
}

cleanup() {
    echo -e "${YELLOW}🧹 Cleaning up...${NC}"
    
    kubectl delete -f k8s/03-consumers.yaml 2>/dev/null || true
    kubectl delete -f k8s/02-producer.yaml 2>/dev/null || true
    kubectl delete -f k8s/01-topics.yaml 2>/dev/null || true
    
    echo -e "${GREEN}✅ Cleanup complete${NC}"
    echo ""
}

show_menu() {
    echo ""
    echo -e "${CYAN}Available commands:${NC}"
    echo -e "  ${NC}build           - Build all Docker images${NC}"
    echo -e "  ${NC}deploy          - Deploy to Kubernetes${NC}"
    echo -e "  ${NC}status          - Show deployment status${NC}"
    echo -e "  ${NC}producer-logs   - Show producer logs (routing)${NC}"
    echo -e "  ${NC}consumer-logs   - Show all consumer logs${NC}"
    echo -e "  ${NC}all-logs        - Show all logs${NC}"
    echo -e "  ${NC}topic-stats     - Show topic message counts${NC}"
    echo -e "  ${NC}compare         - Compare with Message Filter pattern${NC}"
    echo -e "  ${NC}cleanup         - Remove all resources${NC}"
    echo -e "  ${NC}full            - Build, deploy, and show status${NC}"
    echo ""
}

# Parse command line arguments
if [ $# -eq 0 ]; then
    show_menu
    exit 0
fi

case "$1" in
    build)
        build_images
        ;;
    deploy)
        deploy_resources
        ;;
    status)
        show_status
        ;;
    producer-logs)
        show_producer_logs
        ;;
    consumer-logs)
        show_consumer_logs "premium-service"
        show_consumer_logs "basic-service"
        show_consumer_logs "fraud-service"
        show_consumer_logs "regional-service"
        ;;
    all-logs)
        show_all_logs
        ;;
    topic-stats)
        show_topic_stats
        ;;
    compare)
        compare_patterns
        ;;
    cleanup)
        cleanup
        ;;
    full)
        build_images
        deploy_resources
        sleep 10
        show_status
        echo -e "${CYAN}Wait 30 seconds for messages to flow, then run: ./test.sh all-logs${NC}"
        ;;
    *)
        echo -e "${RED}Unknown command: $1${NC}"
        show_menu
        exit 1
        ;;
esac
