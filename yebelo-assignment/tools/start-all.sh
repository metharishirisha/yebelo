#!/bin/bash

echo "Starting YEBELO Trading System..."

# Start Redpanda
docker-compose up -d
sleep 15

# Create topics
docker exec redpanda rpk topic create trade-data --replicas 1 --partitions 1 2>/dev/null || true
docker exec redpanda rpk topic create rsi-data --replicas 1 --partitions 1 2>/dev/null || true

echo "System ready! Access Redpanda Console at http://localhost:8081"