import logging
from typing import Any, Dict, List, Optional, Union
import boto3
from botocore.exceptions import ClientError
from .config import settings

# Configure logger
logger = logging.getLogger("s3_client")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")


class S3ClientWrapper:
    """
    Production-ready S3 Client Wrapper using boto3.
    Enables S3 endpoint url overriding (AWS_S3_ENDPOINT_URL) for VPC endpoint configurations on OpenShift.
    """

    def __init__(self):
        self.default_bucket = settings.AWS_S3_BUCKET
        client_kwargs: Dict[str, Any] = {}
        
        if settings.AWS_S3_ENDPOINT_URL:
            client_kwargs["endpoint_url"] = settings.AWS_S3_ENDPOINT_URL
            logger.info(f"S3 Endpoint URL override detected: {settings.AWS_S3_ENDPOINT_URL}")
        else:
            logger.info("Initializing S3 Client with default AWS endpoints")
            
        if settings.AWS_DEFAULT_REGION:
            client_kwargs["region_name"] = settings.AWS_DEFAULT_REGION
            
        if settings.AWS_ACCESS_KEY_ID and settings.AWS_SECRET_ACCESS_KEY:
            client_kwargs["aws_access_key_id"] = settings.AWS_ACCESS_KEY_ID
            client_kwargs["aws_secret_access_key"] = settings.AWS_SECRET_ACCESS_KEY

        try:
            self.client = boto3.client("s3", **client_kwargs)
            logger.info(f"S3 Client successfully initialized. Default Bucket: {self.default_bucket}")
        except Exception as e:
            logger.error(f"Failed to initialize boto3 S3 client: {e}")
            raise

    def list_objects(self, bucket_name: Optional[str] = None) -> List[Dict[str, Any]]:
        """Lists objects inside the specified S3 bucket."""
        bucket = bucket_name or self.default_bucket
        logger.info(f"Listing objects in bucket: {bucket}")
        try:
            response = self.client.list_objects_v2(Bucket=bucket)
            contents = response.get("Contents", [])
            logger.info(f"Found {len(contents)} object(s) in bucket: {bucket}")
            return contents
        except ClientError as e:
            logger.error(f"Failed to list objects in bucket {bucket}: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error listing objects in bucket {bucket}: {e}")
            raise

    def put_object(
        self,
        key: str,
        body: Union[bytes, str],
        bucket_name: Optional[str] = None,
        content_type: Optional[str] = None
    ) -> Dict[str, Any]:
        """Uploads (puts) an object to the specified S3 bucket."""
        bucket = bucket_name or self.default_bucket
        logger.info(f"Uploading object to bucket={bucket} | Key={key}")
        data = body.encode("utf-8") if isinstance(body, str) else body
        
        extra_args = {}
        if content_type:
            extra_args["ContentType"] = content_type

        try:
            response = self.client.put_object(
                Bucket=bucket,
                Key=key,
                Body=data,
                **extra_args
            )
            logger.info(f"Successfully uploaded key={key} to bucket={bucket}")
            return response
        except ClientError as e:
            logger.error(f"Failed to upload object {key} to bucket {bucket}: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error uploading object {key} to bucket {bucket}: {e}")
            raise

    def get_object(self, key: str, bucket_name: Optional[str] = None) -> bytes:
        """Downloads (gets) an object from the specified S3 bucket."""
        bucket = bucket_name or self.default_bucket
        logger.info(f"Downloading object from bucket={bucket} | Key={key}")
        try:
            response = self.client.get_object(Bucket=bucket, Key=key)
            content = response["Body"].read()
            logger.info(f"Successfully downloaded key={key} from bucket={bucket} (Size: {len(content)} bytes)")
            return content
        except ClientError as e:
            logger.error(f"Failed to download object {key} from bucket {bucket}: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error downloading object {key} from bucket {bucket}: {e}")
            raise
