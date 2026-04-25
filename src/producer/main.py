
import json
import os
from typing import Any, Dict, Optional
from datetime import datetime, timezone, timedelta
from jsonschema import validate, ValidationError, FormatChecker
from kafka import KafkaProducer
from kafka.errors import KafkaError
from dotenv import load_dotenv
import logging
from faker import Faker
import random
import signal
import time

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(module)s - %(message)s",
    level=logging.INFO
)
logger = logging.getLogger(__name__)

load_dotenv(dotenv_path="/app/.env")

fake = Faker()

TRANSACTION_SCHEMA = {
    "type": "object",
    "properties": {
        "transaction_id": {"type": "string", "format": "uuid"},
        "user_id": {"type": "number", "minimum": 1000, "maximum": 9999},
        "amount": {"type": "number", "minimum": 0.01, "maximum": 10000},
        "currency": {"type": "string", "pattern": "^[A-Z]{3}$"},
        "merchant": {"type": "string"},
        "timestamp": {"type": "string", "format": "date-time"},
        "location": {"type": "string", "pattern": "^[A-Z]{2}$"},
        "is_fraud": {"type": "integer", "minimum": 0, "maximum": 1}
    },
    "required": ["transaction_id", "user_id", "amount", "currency", "timestamp", "is_fraud"]
}

class TransactionProducer:
    def __init__(self):
        # Initialize any necessary attributes, such as Kafka producer configuration
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.kafka_username = os.getenv("KAFKA_USERNAME", "user")
        self.kafka_password = os.getenv("KAFKA_PASSWORD", "password")
        self.topic = os.getenv("KAFKA_TOPIC", "transactions")
        self.running = False

        # Initialize Kafka producer
        self.producer_config = {
            "bootstrap_servers": self.bootstrap_servers,
            "client_id": "transaction-producer",
            "compression_type": "gzip",
            "linger_ms": 5,
            "batch_size": 16 * 1024,  # 16 KB
            "value_serializer": lambda v: json.dumps(v).encode("utf-8"),
            "key_serializer": lambda k: k.encode("utf-8"),
        }

        if self.kafka_username and self.kafka_password:
            self.producer_config.update({
                # "security_protocol": "SASL_SSL",  # use in production with TLS certificates
                "security_protocol": "SASL_PLAINTEXT",  # use for local dev
                "sasl_mechanism": "PLAIN",
                "sasl_plain_username": self.kafka_username,
                "sasl_plain_password": self.kafka_password,
            })
        else:
            self.producer_config.update({
                "security_protocol": "PLAINTEXT",
            })

        try:
            self.producer = KafkaProducer(**self.producer_config)
            logger.info("Kafka producer initialized successfully.")

        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {str(e)}")
            raise e
        
        self.comporomised_users = set(random.sample(range(1000, 9999), 50)) #0.5% of the users are compromised
        self.high_risk_merchants = ['QuickCash', 'FastLoans', 'MoneyExpress']
        self.fraud_pattern_weights = {
            'account_takeover': 0.4, #40% of the fraud cases are account takeover
            'card_testing': 0.3, #30% of the fraud cases are card testing
            'merchant_collusion': 0.2, #20% of the fraud cases are merchant collusion
            'geographical_anomaly': 0.1 #10% of the fraud cases are geographical anomaly
        }

        #Configure graceful shutdown
        signal.signal(signal.SIGINT, self.shutdown)
        signal.signal(signal.SIGTERM, self.shutdown)

    def shutdown(self, signum=None, frame=None):
        logger.info("Shutting down transaction producer...")
        if self.running:
            logger.info("Initiating graceful shutdown...")
            self.running = False

            if self.producer:
                self.producer.flush()  # Ensure all messages are sent before exiting
                self.producer.close()  # Close the producer to release resources

            logger.info("Producer shutdown complete.")

    def delivery_report(self, record_metadata):
        """Called on successful message delivery."""
        logger.info(f"Message delivered to {record_metadata.topic} [{record_metadata.partition}] at offset {record_metadata.offset}")

    def delivery_error(self, err):
        """Called on message delivery failure."""
        logger.error(f"Message delivery failed: {err}")
    
    def validate_transaction(self, transaction: Dict[str, Any]) -> bool:
        try:
            validate(
                instance=transaction,
                schema=TRANSACTION_SCHEMA,
                format_checker=FormatChecker()
                )
        
        except ValidationError as e:
            logger.error(f"Invalid transaction: {e.message}")
            return False
        
        return True

    def generate_transaction(self) -> Optional[Dict[str, Any]]:
        transaction = {
            'transaction_id': fake.uuid4(),
            'user_id': random.randint(1000, 9999),
            'amount': round(random.uniform(0.01, 10000.0), 2),
            'currency': 'USD',
            'merchant': fake.company(),
            'timestamp': (datetime.now(timezone.utc) + timedelta(seconds=random.randint(-300, 3000))).isoformat(),
            'location': fake.country_code(),
            'is_fraud': 0
        }

        is_fraud = 0
        amount = transaction['amount']
        user_id = transaction['user_id']
        merchant = transaction['merchant']

        # account takeover case
        if user_id in self.comporomised_users and amount > 500:
            if random.random() < 0.3:
                is_fraud = 1
                transaction['amount'] = random.uniform(500, 10000) #Fraudulent transactions tend to be higher amounts
                transaction['merchant'] = random.choice(self.high_risk_merchants)

        # card testing case
        if not is_fraud and amount < 2.0:
            #simulate rapid small transactions
            if user_id % 1000 == 0 and random.random() < 0.25:
                is_fraud = 1
                transaction['amount'] = round(random.uniform(0.01, 2), 2) #Fraudulent transactions tend to be higher amounts
                transaction['location'] = 'US'

        #merchant collusion case
        if not is_fraud and merchant in self.high_risk_merchants:
            if amount > 3000 and random.random() < 0.2:
                is_fraud = 1
                transaction['amount'] = round(random.uniform(300, 1500), 2) #Fraudulent transactions tend to be higher amounts   

        #geographical anomaly case
        if not is_fraud:
            if user_id % 500 == 0 and random.random() < 0.1:
                is_fraud = 1
                transaction['location'] = random.choice(['GB', 'RU', 'CN']) #Fraudulent transactions often come from high risk countries

        #Baseline for random fraud
        if not is_fraud and random.random() < 0.002:
            is_fraud = 1
            transaction['amount'] = random.uniform(100, 2000)
            
        # ensure the final fraud rate is between 1-2%
        transaction['is_fraud'] = is_fraud if random.random() < 0.985 else 0

        #validate modified transactions
        if self.validate_transaction(transaction):
            return transaction  

    def send_transactions(self) -> bool:
        """ Generate and send a batch of transactions to Kafka."""
        try:
            transaction = self.generate_transaction()
            if not transaction:
                return False

            self.producer.send(
                self.topic,
                key=transaction['transaction_id'],
                value=transaction
            ).add_callback(self.delivery_report).add_errback(self.delivery_error)

            return True

        except Exception as e:
            logger.error(f"Error sending transactions: {str(e)}")
            return False

    def run_continuous_production(self, interval: float=0.0):
        """ Run continuous message generation with graceful shutdown."""
        self.running = True
        logger.info("Starting continuous transaction production... for topic: %s", self.topic)

        try:
            while self.running:
                if self.send_transactions():
                    time.sleep(interval)
        finally:
            self.shutdown()

if __name__ == "__main__":
    producer = TransactionProducer()
    producer.run_continuous_production()