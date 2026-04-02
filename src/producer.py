import os
import json
import time
import random
import logging
from datetime import datetime
from dotenv import load_dotenv

# Confluent & Avro dependencies
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from faker import Faker

# Configure logging for professional observability
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv()
fake = Faker()

def delivery_report(err, msg):
    """
    Callback triggered on message delivery success or failure.
    Equivalent to an 'ACK' in networking protocols.
    """
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Transaction delivered to {msg.topic()} [Partition: {msg.partition()} | Offset: {msg.offset()}]")

def main():
    # 1. Schema Registry Client Configuration
    sr_conf = {
        'url': os.getenv('SCHEMA_REGISTRY_URL'),
        'basic.auth.user.info': f"{os.getenv('SCHEMA_REGISTRY_API_KEY')}:{os.getenv('SCHEMA_REGISTRY_API_SECRET')}"
    }
    schema_registry_client = SchemaRegistryClient(sr_conf)

    # 2. Load Avro Schema Definition
    try:
        with open("schemas/transaction.avsc") as f:
            schema_str = f.read()
    except FileNotFoundError:
        logger.error("Schema file not found. Ensure schemas/transaction.avsc exists.")
        return

    # Initialize Avro Serializer
    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    # 3. Kafka Producer Configuration
    producer_conf = {
        'bootstrap.servers': os.getenv('CONFLUENT_BOOTSTRAP_SERVER'),
        'security.protocol': 'SASL_SSL',
        'sasl.mechanisms': 'PLAIN',
        'sasl.username': os.getenv('CONFLUENT_API_KEY'),
        'sasl.password': os.getenv('CONFLUENT_API_SECRET'),
        'client.id': 'fraud-detection-producer-v1',
        'acks': 'all'  # Ensure maximum durability for financial data
    }
    producer = Producer(producer_conf)

    topic = "transactions.raw"
    logger.info(f"Starting transaction simulation to topic: {topic}")

    try:
        while True:
            # Simulation Logic: 10% chance of a high-value/suspicious transaction
            is_suspicious = random.random() < 0.1
            amount = round(random.uniform(1200, 5000), 2) if is_suspicious else round(random.uniform(5, 400), 2)
            
            # Create a consistent transaction record based on our Avro contract
            transaction_data = {
                "tx_id": fake.uuid4(),
                "card_id": f"CARD-{random.randint(10, 25)}", # Small set of cards to trigger velocity checks
                "amount": amount,
                "currency": "USD",
                "merchant_id": f"MERCH-{random.randint(100, 999)}",
                "location": {
                    "lat": float(fake.latitude()),
                    "lon": float(fake.longitude())
                },
                "timestamp": int(time.time() * 1000)
            }

            # Produce the serialized record
            producer.produce(
                topic=topic,
                key=transaction_data["tx_id"],
                value=avro_serializer(transaction_data, SerializationContext(topic, MessageField.VALUE)),
                on_delivery=delivery_report
            )
            
            # Serve delivery callbacks from previous produce calls
            producer.poll(0)
            time.sleep(1.5)

    except KeyboardInterrupt:
        logger.info("Simulation stopped by user.")
    finally:
        logger.info("Flushing remaining messages...")
        producer.flush()

if __name__ == "__main__":
    main()