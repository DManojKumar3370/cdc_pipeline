#!/bin/bash

# Download Debezium PostgreSQL connector
curl -O https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/2.3.1.Final/debezium-connector-postgres-2.3.1.Final-plugin.tar.gz

# Extract to Kafka Connect plugins directory
tar -xzf debezium-connector-postgres-2.3.1.Final-plugin.tar.gz -C /usr/local/share/kafka/plugins/

rm debezium-connector-postgres-2.3.1.Final-plugin.tar.gz
