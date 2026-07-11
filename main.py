import argparse
import logging
import sys
from typing import Optional

from app.api_client import ExternalAPIClient
from app.config import settings
from app.db_client import PostgreSQLPoolManager
from app.kafka_client import KafkaConsumerWrapper, KafkaProducerWrapper
from app.s3_client import S3ClientWrapper

# Configure root logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s (%(filename)s:%(lineno)d): %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("main")


def run_api_test() -> None:
    logger.info("=== Starting REST API Client Test ===")
    try:
        with ExternalAPIClient() as client:
            # Test GET request
            logger.info("Testing GET request to /get...")
            get_res = client.get("/get", params={"test_param": "openshift_prototype"})
            logger.info(f"GET Response headers summary: {list(get_res.get('headers', {}).keys())}")
            
            # Test POST request
            logger.info("Testing POST request to /post...")
            post_payload = {"framework": "python", "platform": "openshift", "status": "testing"}
            post_res = client.post("/post", json_data=post_payload)
            logger.info(f"POST Response echo data: {post_res.get('json')}")
            
        logger.info("=== REST API Client Test: SUCCESS ===\n")
    except Exception as e:
        logger.error(f"=== REST API Client Test: FAILED ({e}) ===\n")


def run_db_test() -> None:
    logger.info("=== Starting PostgreSQL Connection Pool Test ===")
    db_manager = None
    try:
        db_manager = PostgreSQLPoolManager()
        success = db_manager.execute_test_query()
        if success:
            logger.info("Executing custom dummy table select test...")
            # Run a dummy query to fetch db system time
            res = db_manager.execute_query("SELECT NOW() as current_time;")
            logger.info(f"Database Current Time result: {res}")
            logger.info("=== PostgreSQL Connection Pool Test: SUCCESS ===\n")
        else:
            logger.error("=== PostgreSQL Connection Pool Test: FAILED (Test query returned negative status) ===\n")
    except Exception as e:
        logger.error(f"=== PostgreSQL Connection Pool Test: FAILED ({e}) ===\n")
    finally:
        if db_manager:
            db_manager.close_all_connections()


def run_s3_test() -> None:
    logger.info("=== Starting S3 Client Test ===")
    try:
        s3 = S3ClientWrapper()
        
        # Test put object
        test_key = "openshift_prototype_test.txt"
        test_content = "Hello, OpenShift! This is an S3 VPC Endpoint connectivity test."
        logger.info(f"Uploading file to S3: '{test_key}'...")
        s3.put_object(key=test_key, body=test_content, content_type="text/plain")
        
        # Test list objects
        logger.info("Listing objects in S3 bucket...")
        objects = s3.list_objects()
        for obj in objects:
            logger.info(f" - Found object: {obj.get('Key')} ({obj.get('Size')} bytes)")
            
        # Test get object
        logger.info(f"Downloading file from S3: '{test_key}'...")
        downloaded_bytes = s3.get_object(key=test_key)
        downloaded_str = downloaded_bytes.decode("utf-8")
        logger.info(f"Downloaded content match: {downloaded_str == test_content}")
        logger.info(f"Content: '{downloaded_str}'")
        
        logger.info("=== S3 Client Test: SUCCESS ===\n")
    except Exception as e:
        logger.error(f"=== S3 Client Test: FAILED ({e}) ===\n")


def run_kafka_produce_test() -> None:
    logger.info("=== Starting Kafka Producer Test ===")
    try:
        producer = KafkaProducerWrapper()
        test_payload = {
            "msg_id": "evt_10029",
            "message": "Enterprise message produced from OpenShift Pod",
            "status": "PRODUCED"
        }
        producer.send_json_message(topic=settings.KAFKA_TOPIC, key="key_123", value=test_payload)
        producer.flush()
        logger.info("=== Kafka Producer Test: SUCCESS ===\n")
    except Exception as e:
        logger.error(f"=== Kafka Producer Test: FAILED ({e}) ===\n")


def run_kafka_consume_test(max_msg: Optional[int] = 1) -> None:
    logger.info(f"=== Starting Kafka Consumer Test (max_messages={max_msg}) ===")
    try:
        consumer = KafkaConsumerWrapper()
        
        def mock_processor(key: Optional[str], payload: dict):
            logger.info(f"Processed message successfully! Key: {key} | Payload: {payload}")
            
        consumer.consume_loop(
            topic=settings.KAFKA_TOPIC,
            message_handler=mock_processor,
            max_messages=max_msg
        )
        logger.info("=== Kafka Consumer Test: SUCCESS ===\n")
    except Exception as e:
        logger.error(f"=== Kafka Consumer Test: FAILED ({e}) ===\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Enterprise Python OpenShift Prototype Manager")
    parser.add_argument("--test-api", action="store_true", help="Run REST API client tests")
    parser.add_argument("--test-db", action="store_true", help="Run PostgreSQL connection pool tests")
    parser.add_argument("--test-s3", action="store_true", help="Run AWS S3 VPC endpoint client tests")
    parser.add_argument("--kafka-produce", action="store_true", help="Produce test message to Kafka topic")
    parser.add_argument("--kafka-consume", action="store_true", help="Run consumer loop for Kafka topic")
    parser.add_argument("--consume-limit", type=int, default=1, help="Limit number of messages to consume in test")
    
    args = parser.parse_args()
    
    # If no flags are provided, default to testing all components
    run_all = not (args.test_api or args.test_db or args.test_s3 or args.kafka_produce or args.kafka_consume)
    
    logger.info("Starting Enterprise Prototype Integration Suite...")
    
    if run_all or args.test_api:
        run_api_test()
        
    if run_all or args.test_db:
        run_db_test()
        
    if run_all or args.test_s3:
        run_s3_test()
        
    if run_all or args.kafka_produce:
        run_kafka_produce_test()
        
    if run_all or args.kafka_consume:
        run_kafka_consume_test(max_msg=args.consume_limit)
        
    logger.info("Prototype verification run completed.")


if __name__ == "__main__":
    main()
