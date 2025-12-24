#!/bin/bash
docker exec -it kafka kafka-topics --create \
  --topic web-logs \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1