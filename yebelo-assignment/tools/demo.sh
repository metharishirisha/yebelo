#!/bin/bash

echo "Validating YEBELO System..."

# Check Docker
docker-compose ps

# Check topics
docker exec redpanda rpk topic list

# Check messages
echo "Trade data messages:"
docker exec redpanda rpk topic consume trade-data --num 5

echo "RSI data messages:"
docker exec redpanda rpk topic consume rsi-data --num 5

echo "Validation complete!"