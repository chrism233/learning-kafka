#!/bin/bash
# Build all Docker images for Exercise 02

set -e

CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${CYAN}Building Docker images for Exercise 02...${NC}"
echo ""

declare -a images=(
    "order-producer:./producer"
    "email-consumer:./consumers/email-service"
    "analytics-consumer:./consumers/analytics-service"
    "inventory-consumer:./consumers/inventory-service"
)

for img in "${images[@]}"; do
    IFS=':' read -r name path <<< "$img"
    
    echo -e "${YELLOW}Building $name...${NC}"
    if docker build -t "$name:latest" "$path"; then
        echo -e "${GREEN}✅ $name built successfully${NC}"
    else
        echo -e "${RED}❌ Failed to build $name${NC}"
        exit 1
    fi
    echo ""
done

echo -e "${GREEN}✅ All images built successfully!${NC}"
echo ""
echo -e "${CYAN}Built images:${NC}"
docker images | grep -E "order-producer|email-consumer|analytics-consumer|inventory-consumer"
