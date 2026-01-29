import json
import logging
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values
import os
import sys
import time
from decimal import Decimal

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class CDCConsumer:
    def __init__(self):
        """Initialize CDC consumer"""
        self.kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:29092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC', 'dbserver1.public.products')
        
        self.target_db_host = os.getenv('TARGET_DB_HOST', 'target-db')
        self.target_db_port = os.getenv('TARGET_DB_PORT', '5432')
        self.target_db_name = os.getenv('TARGET_DB_NAME', 'target_db')
        self.target_db_user = os.getenv('TARGET_DB_USER', 'postgres')
        self.target_db_password = os.getenv('TARGET_DB_PASSWORD', 'postgres')
        
        self.consumer = None
        self.db_connection = None
        
    def connect_kafka(self):
        """Connect to Kafka broker"""
        try:
            logger.info(f"Connecting to Kafka broker: {self.kafka_broker}")
            self.consumer = KafkaConsumer(
                self.kafka_topic,
                bootstrap_servers=self.kafka_broker,
                group_id='cdc-consumer-group',
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                enable_auto_commit=True,
                session_timeout_ms=30000
            )
            logger.info("Connected to Kafka successfully")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def connect_db(self):
        """Connect to target PostgreSQL database"""
        try:
            logger.info(f"Connecting to target database: {self.target_db_host}")
            self.db_connection = psycopg2.connect(
                host=self.target_db_host,
                port=self.target_db_port,
                database=self.target_db_name,
                user=self.target_db_user,
                password=self.target_db_password
            )
            logger.info("Connected to target database successfully")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise
    
    def transform_data(self, source_data):
        """Transform source data to target schema"""
        transformed = {}
        
        # Map fields
        transformed['id'] = source_data.get('id')
        transformed['name'] = source_data.get('name')
        
        # Convert price_cents to price_dollars
        price_cents = source_data.get('price_cents')
        if price_cents is not None:
            transformed['price_dollars'] = Decimal(price_cents) / 100
        else:
            transformed['price_dollars'] = Decimal('0.00')
        
        # Map created_at to source_created_at
        transformed['source_created_at'] = source_data.get('created_at')
        
        return transformed
    
    def handle_create(self, data):
        """Handle INSERT operation (upsert)"""
        try:
            transformed = self.transform_data(data)
            
            cursor = self.db_connection.cursor()
            
            # UPSERT operation
            sql = """
                INSERT INTO public.products_replicated 
                (id, name, price_dollars, source_created_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    name = EXCLUDED.name,
                    price_dollars = EXCLUDED.price_dollars,
                    source_created_at = EXCLUDED.source_created_at
            """
            
            cursor.execute(sql, (
                transformed['id'],
                transformed['name'],
                transformed['price_dollars'],
                transformed['source_created_at']
            ))
            
            self.db_connection.commit()
            logger.info(f"INSERT: Created/Updated product id={transformed['id']}")
            cursor.close()
        except Exception as e:
            logger.error(f"Error handling CREATE operation: {e}")
            self.db_connection.rollback()
    
    def handle_update(self, data):
        """Handle UPDATE operation (upsert)"""
        try:
            transformed = self.transform_data(data)
            
            cursor = self.db_connection.cursor()
            
            # UPSERT operation
            sql = """
                INSERT INTO public.products_replicated 
                (id, name, price_dollars, source_created_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    name = EXCLUDED.name,
                    price_dollars = EXCLUDED.price_dollars,
                    source_created_at = EXCLUDED.source_created_at
            """
            
            cursor.execute(sql, (
                transformed['id'],
                transformed['name'],
                transformed['price_dollars'],
                transformed['source_created_at']
            ))
            
            self.db_connection.commit()
            logger.info(f"UPDATE: Updated product id={transformed['id']}")
            cursor.close()
        except Exception as e:
            logger.error(f"Error handling UPDATE operation: {e}")
            self.db_connection.rollback()
    
    def handle_delete(self, product_id):
        """Handle DELETE operation"""
        try:
            cursor = self.db_connection.cursor()
            
            sql = "DELETE FROM public.products_replicated WHERE id = %s"
            cursor
