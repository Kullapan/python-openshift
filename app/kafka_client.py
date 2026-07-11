import json
import logging
from typing import Any, Callable, Dict, Optional
from confluent_kafka import Consumer, KafkaError, Producer
from .config import settings

# Configure logger
logger = logging.getLogger("kafka_client")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")


def _get_security_config() -> Dict[str, Any]:
    """Helper to extract security configurations from settings."""
    config = {}
    if settings.KAFKA_SECURITY_PROTOCOL and settings.KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        config["security.protocol"] = settings.KAFKA_SECURITY_PROTOCOL
        
        if settings.KAFKA_SASL_MECHANISM:
            config["sasl.mechanism"] = settings.KAFKA_SASL_MECHANISM
        if settings.KAFKA_SASL_USERNAME:
            config["sasl.username"] = settings.KAFKA_SASL_USERNAME
        if settings.KAFKA_SASL_PASSWORD:
            config["sasl.password"] = settings.KAFKA_SASL_PASSWORD
            
    return config


class KafkaProducerWrapper:
    """Wrapper around confluent_kafka.Producer."""

    def __init__(self):
        conf = {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "openshift-prototype-producer",
            **_get_security_config()
        }
        logger.info(f"Initializing Kafka Producer. Brokers: {settings.KAFKA_BOOTSTRAP_SERVERS}")
        self.producer = Producer(conf)

    def _delivery_report(self, err, msg):
        """Callback to log delivery success or failure."""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(
                f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
            )

    def send_json_message(self, topic: str, key: str, value: Dict[str, Any]) -> None:
        """Sends a JSON message to a Kafka topic."""
        try:
            serialized_value = json.dumps(value).encode("utf-8")
            logger.info(f"Producing message to topic={topic} | Key: {key}")
            
            self.producer.produce(
                topic,
                key=key.encode("utf-8") if key else None,
                value=serialized_value,
                callback=self._delivery_report
            )
            self.producer.poll(0)
        except Exception as e:
            logger.error(f"Error producing message to Kafka: {e}")
            raise

    def flush(self, timeout: float = 10.0) -> int:
        """Flush the producer queue."""
        logger.info("Flushing Producer queue...")
        return self.producer.flush(timeout)


class KafkaConsumerWrapper:
    """Wrapper around confluent_kafka.Consumer."""

    def __init__(self, group_id: Optional[str] = None):
        self.group_id = group_id or settings.KAFKA_CONSUMER_GROUP_ID
        conf = {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "client.id": "openshift-prototype-consumer",
            **_get_security_config()
        }
        logger.info(
            f"Initializing Kafka Consumer. Brokers: {settings.KAFKA_BOOTSTRAP_SERVERS} | Group ID: {self.group_id}"
        )
        self.consumer = Consumer(conf)

    def consume_loop(
        self,
        topic: str,
        message_handler: Callable[[Optional[str], Dict[str, Any]], None],
        max_messages: Optional[int] = None
    ) -> None:
        """Subscribes to a topic and starts a loop to consume and process incoming messages."""
        try:
            self.consumer.subscribe([topic])
            logger.info(f"Successfully subscribed to topic: {topic}. Starting polling loop...")
            
            msg_count = 0
            while True:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Reached end of partition {msg.partition()} at offset {msg.offset()}")
                    else:
                        logger.error(f"Consumer error occurred: {msg.error()}")
                    continue

                try:
                    raw_key = msg.key()
                    key = raw_key.decode("utf-8") if raw_key else None
                    value = json.loads(msg.value().decode("utf-8"))
                    
                    logger.info(f"Received message from topic {msg.topic()} [{msg.partition()}] offset {msg.offset()}")
                    message_handler(key, value)
                except json.JSONDecodeError as jde:
                    logger.error(f"Failed to decode JSON value from Kafka: {jde} | Value: {msg.value()}")
                except Exception as e:
                    logger.error(f"Error handling processed message: {e}")

                msg_count += 1
                if max_messages is not None and msg_count >= max_messages:
                    logger.info(f"Reached message limit of {max_messages}. Stopping loop.")
                    break
        except KeyboardInterrupt:
            logger.info("Kafka consumer poll loop interrupted by keyboard.")
        finally:
            logger.info("Closing Kafka consumer...")
            self.consumer.close()
