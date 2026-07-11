import logging
from typing import Any, Dict, Optional
import httpx
from .config import settings

# Configure logger
logger = logging.getLogger("api_client")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")


class ExternalAPIClient:
    """
    A production-ready REST API client built using `httpx`.
    Handles timeouts, checks HTTP status codes, and logs operations.
    """

    def __init__(self, base_url: Optional[str] = None, timeout: Optional[float] = None):
        self.base_url = base_url or settings.API_BASE_URL
        self.timeout = timeout if timeout is not None else settings.API_TIMEOUT_SECONDS
        
        # Initialize httpx Client
        self.client = httpx.Client(
            base_url=self.base_url,
            timeout=httpx.Timeout(self.timeout),
            headers={"Content-Type": "application/json", "Accept": "application/json"}
        )
        logger.info(f"Initialized REST API Client targeting base_url={self.base_url} with timeout={self.timeout}s")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP client transport."""
        self.client.close()
        logger.info("Closed REST API Client connection.")

    def get(self, endpoint: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Perform a GET request.
        """
        url = f"{self.base_url.rstrip('/')}/{endpoint.lstrip('/')}"
        logger.info(f"Sending GET request to: {url} | Params: {params}")
        
        try:
            response = self.client.get(endpoint, params=params)
            response.raise_for_status()
            logger.info(f"GET {endpoint} completed successfully (Status Code: {response.status_code})")
            return response.json()

        except httpx.HTTPStatusError as exc:
            logger.error(
                f"HTTP status error for GET {endpoint}: {exc.response.status_code} - {exc.response.text}"
            )
            raise
        except httpx.TimeoutException as exc:
            logger.error(f"Timeout occurred during GET {endpoint}: {exc}")
            raise
        except httpx.RequestError as exc:
            logger.error(f"Network error occurred during GET {endpoint}: {exc}")
            raise
        except Exception as exc:
            logger.error(f"Unexpected error occurred during GET {endpoint}: {exc}")
            raise

    def post(self, endpoint: str, json_data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Perform a POST request.
        """
        url = f"{self.base_url.rstrip('/')}/{endpoint.lstrip('/')}"
        logger.info(f"Sending POST request to: {url}")
        
        try:
            response = self.client.post(endpoint, json=json_data)
            response.raise_for_status()
            logger.info(f"POST {endpoint} completed successfully (Status Code: {response.status_code})")
            return response.json()

        except httpx.HTTPStatusError as exc:
            logger.error(
                f"HTTP status error for POST {endpoint}: {exc.response.status_code} - {exc.response.text}"
            )
            raise
        except httpx.TimeoutException as exc:
            logger.error(f"Timeout occurred during POST {endpoint}: {exc}")
            raise
        except httpx.RequestError as exc:
            logger.error(f"Network error occurred during POST {endpoint}: {exc}")
            raise
        except Exception as exc:
            logger.error(f"Unexpected error occurred during POST {endpoint}: {exc}")
            raise
