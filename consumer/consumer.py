import json
import logging
from kafka import KafkaConsumer
import psycopg2
import os
import time
from decimal import Decimal

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CDCConsumer:
    def __init__(self):
        self.kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:29092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC', 'dbserver1.public.products')
        self.target_db_host = os.getenv('TARGET_DB_HOST', 'target-db')
        self.target_db_port = int(os.getenv('TARGET_DB_PORT', '5432'))
        self.target_db_name = os.getenv('TARGET_DB_NAME', 'target_db')
        self.target_db_user = os.getenv('TARGET_DB_USER', 'postgres')
        self.target_db_password = os.getenv('TARGET_DB_PASSWORD', 'postgres')
        self.consumer = None
        self.db_connection = None
        
    def connect_kafka(self):
        logger.info(f"Connecting to Kafka: {self.kafka_broker}")
        self.consumer = KafkaConsumer(
            self.kafka_topic,
            bootstrap_servers=self.kafka_broker,
            group_id='cdc-consumer-group',
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
            enable_auto_commit=True
        )
        logger.info("Connected to Kafka successfully")
    
    def connect_db(self):
        logger.info(f"Connecting to database: {self.target_db_host}")
        self.db_connection = psycopg2.connect(
            host=self.target_db_host,
            port=self.target_db_port,
            database=self.target_db_name,
            user=self.target_db_user,
            password=self.target_db_password
        )
        logger.info("Connected to database successfully")
    
    def transform_data(self, source_data):
        price_cents = source_data.get('price_cents', 0)
        price_dollars = Decimal(price_cents) / 100 if price_cents else Decimal('0.00')
        return {
            'id': source_data.get('id'),
            'name': source_data.get('name'),
            'price_dollars': price_dollars,
            'source_created_at': source_data.get('created_at')
        }
    
    def handle_create(self, data):
        try:
            transformed = self.transform_data(data)
            cursor = self.db_connection.cursor()
            sql = """INSERT INTO public.products_replicated (id, name, price_dollars, source_created_at)
                     VALUES (%s, %s, %s, %s)
                     ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price_dollars = EXCLUDED.price_dollars"""
            cursor.execute(sql, (transformed['id'], transformed['name'], transformed['price_dollars'], transformed['source_created_at']))
            self.db_connection.commit()
            logger.info(f"INSERT: id={transformed['id']}")
            cursor.close()
        except Exception as e:
            logger.error(f"Error in CREATE: {e}")
            self.db_connection.rollback()
    
    def handle_update(self, data):
        try:
            transformed = self.transform_data(data)
            cursor = self.db_connection.cursor()
            sql = """INSERT INTO public.products_replicated (id, name, price_dollars, source_created_at)
                     VALUES (%s, %s, %s, %s)
                     ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price_dollars = EXCLUDED.price_dollars"""
            cursor.execute(sql, (transformed['id'], transformed['name'], transformed['price_dollars'], transformed['source_created_at']))
            self.db_connection.commit()
            logger.info(f"UPDATE: id={transformed['id']}")
            cursor.close()
        except Exception as e:
            logger.error(f"Error in UPDATE: {e}")
            self.db_connection.rollback()
    
    def handle_delete(self, product_id):
        try:
            cursor = self.db_connection.cursor()
            cursor.execute("DELETE FROM public.products_replicated WHERE id = %s", (product_id,))
            self.db_connection.commit()
            logger.info(f"DELETE: id={product_id}")
            cursor.close()
        except Exception as e:
            logger.error(f"Error in DELETE: {e}")
            self.db_connection.rollback()
    
    def process_message(self, message):
        if message.value is None:
            logger.debug(f"Tombstone message: {message.key}")
            return
        payload = message.value
        operation = payload.get('op')
        before_data = payload.get('before')
        after_data = payload.get('after')
        
        if operation == 'c' and after_data:
            self.handle_create(after_data)
        elif operation == 'u' and after_data:
            self.handle_update(after_data)
        elif operation == 'd' and before_data:
            self.handle_delete(before_data.get('id'))
    
    def run(self):
        try:
            self.connect_kafka()
            self.connect_db()
            logger.info(f"Listening to topic: {self.kafka_topic}")
            for message in self.consumer:
                try:
                    self.process_message(message)
                except Exception as e:
                    logger.error(f"Message processing error: {e}")
        except KeyboardInterrupt:
            logger.info("Interrupted")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.db_connection:
                self.db_connection.close()
            logger.info("Consumer stopped")

if __name__ == '__main__':
    consumer = CDCConsumer()
    consumer.run()
