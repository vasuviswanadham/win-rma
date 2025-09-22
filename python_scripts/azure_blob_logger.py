# azure_blob_logger.py

import logging
from io import StringIO
from datetime import datetime
from threading import Thread, Event
import time
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
from azure.storage.blob import BlobServiceClient
from config_loader import load_config  # your existing config loader


class AzureBlobLogHandler(logging.Handler):
    """Logging handler that writes logs directly to Azure Blob Storage with auto-flush."""
    def __init__(self, container_client, blob_name, flush_interval=5):
        """
        :param container_client: Azure Blob container client
        :param blob_name: Name of the blob to write logs
        :param flush_interval: Flush interval in seconds
        """
        super().__init__()
        self.container_client = container_client
        self.blob_name = blob_name
        self.buffer = StringIO()
        self.flush_interval = flush_interval

        # Thread control
        self._stop_event = Event()
        self._thread = Thread(target=self._auto_flush, daemon=True)
        self._thread.start()

    def emit(self, record):
        msg = self.format(record)
        self.buffer.write(msg + "\n")

    def flush(self):
        """Upload current buffer to blob."""
        if self.buffer.tell() == 0:
            return  # nothing to flush
        self.buffer.seek(0)
        data = self.buffer.read()
        blob_client = self.container_client.get_blob_client(self.blob_name)
        blob_client.upload_blob(data, overwrite=True)
        self.buffer = StringIO()  # reset buffer

    def _auto_flush(self):
        while not self._stop_event.is_set():
            time.sleep(self.flush_interval)
            self.flush()

    def close(self):
        """Stop the auto-flush thread and flush remaining logs."""
        self._stop_event.set()
        self._thread.join()
        self.flush()
        super().close()


def create_blob_logger(name: str, container_client, blob_name: str, level=logging.INFO, flush_interval=5):
    """Create a logger that writes directly to a blob with auto-flush."""
    handler = AzureBlobLogHandler(container_client, blob_name, flush_interval)
    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.addHandler(handler)
    return logger


def get_migration_and_summary_loggers(
    key_vault_name: str = "win-rma",
    secret_name: str = "adls-connection-string",
    container_name: str = "migration",
    flush_interval: int = 5
):
    """
    Load config, fetch connection string from Key Vault,
    create Azure Blob container client, and return migration and summary loggers.
    """
    # Load configuration
    config = load_config()
    today_str = datetime.now().strftime('%Y-%m-%d')
    report_type = config["report"]["type"]
    report_name = config["report"]["name"]

    # Build blob log paths
    azure_log_path = f'{config["paths"]["azure_log_path"]}/{report_type}/{today_str}/{report_name}'
    migration_blob = f"{azure_log_path}/migration_{today_str}.log"
    summary_blob = f"{azure_log_path}/summary_{today_str}.log"

    # Authenticate to Key Vault and get connection string
    kv_uri = f"https://{key_vault_name}.vault.azure.net/"
    credential = DefaultAzureCredential()
    secret_client = SecretClient(vault_url=kv_uri, credential=credential)
    retrieved_secret = secret_client.get_secret(secret_name)
    connection_string = retrieved_secret.value

    # Create Blob container client
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    container_client = blob_service_client.get_container_client(container_name)
    # print(f"Using container: {container_client.container_name}")

    # Create loggers with auto-flush
    migration_logger = create_blob_logger("MigrationLogger", container_client, migration_blob, flush_interval=flush_interval)
    summary_logger = create_blob_logger("SummaryLogger", container_client, summary_blob, flush_interval=flush_interval)

    return migration_logger, summary_logger, container_client
