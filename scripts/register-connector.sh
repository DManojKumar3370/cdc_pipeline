echo "Waiting for Kafka Connect to be ready..."
for i in {1..60}; do
  if curl -f http://localhost:8083/connectors 2>/dev/null; then
    echo "Kafka Connect is ready!"
    break
  fi
  echo "Attempt $i: Waiting for Kafka Connect..."
  sleep 2
done

echo "Registering Debezium connector..."
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @/app/config/debezium-pg-connector.json || true

sleep 5

echo "Connector registration initiated"
curl http://localhost:8083/connectors || true
