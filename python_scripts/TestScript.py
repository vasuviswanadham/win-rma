from io import StringIO
from config_loader import load_config
from azure_blob_logger import get_migration_and_summary_loggers
from azure.storage.filedatalake import DataLakeServiceClient
from azure.storage.blob import BlobServiceClient, ContentSettings
from azure.identity import DefaultAzureCredential
from azure.ai.projects import AIProjectClient
from azure.ai.agents.models import MessageRole
from datetime import datetime

# Load configuration from config.yaml
config = load_config()
today_str = datetime.now().strftime('%Y-%m-%d')

# Use config values instead of hardcoded paths/names
INPUT_PATH = config["paths"]["input_path"]
TEMPLATE_PATH = f"{config["paths"]["azure_template_path"]}/"
METADATA_PATH = f'{config["paths"]["azure_metadata_path"]}/{config["report"]["type"]}/{config["report"]["name"]}'
# LOG_PATH = f'{config["paths"]["log_path"]}/{config["report"]["type"]}/{today_str}/{config["report"]["name"]}'
OUTPUT_PATH = f'{config["paths"]["azure_output_path"]}/{config["report"]["type"]}/{config["report"]["name"]}/'
REPORT_TYPE = config["report"]["type"]
REPORT_NAME = config["report"]["name"]
REPORT_NAME_WITH_EXT = REPORT_NAME + ".twb" if REPORT_TYPE == "Tableau" else ".qvf"
REPORT_FILE_PATH = f"{INPUT_PATH}/{REPORT_TYPE}/{REPORT_NAME_WITH_EXT}"
PROJECT_ENDPOINT = config["ai"]["project_endpoint"]
AGENT_ID = config["ai"]["agent_id"]



# Get loggers with 2-second auto-flush interval
migration_logger, summary_logger, container_client = get_migration_and_summary_loggers(flush_interval=2)

def create_powerbi_project(input_folder, output_folder):
    # Delete output_folder if it exists
    from azure.keyvault.secrets import SecretClient
    key_vault_url = "https://win-rma.vault.azure.net/"
    secret_name = "adls-connection-string"
    credential = DefaultAzureCredential()
    secret_client = SecretClient(vault_url=key_vault_url, credential=credential)
    adls_connection_string = secret_client.get_secret(secret_name).value

    service_client = DataLakeServiceClient.from_connection_string(adls_connection_string)
    file_system_client = service_client.get_file_system_client("migration")
  

    try:
        dir_client = file_system_client.get_directory_client(output_folder)
        if dir_client.exists():
            print(f"Deleting existing output folder: {output_folder}")
            dir_client.delete_directory()
    except Exception as e:
        print(f"Warning: Could not check/delete output folder: {e}")

    # Copy template files into new folder and rename all the files and folders
    print(f"1. Creating Power BI project in: {output_folder}")
    print("input_folder:", input_folder)
    print("output_folder:", output_folder)

    # List all files in source directory recursively
    paths = file_system_client.get_paths(path=input_folder, recursive=True)
    
    print("Path--->", paths)
    for path in paths:
        print("-------------->", path.name)
        if path.is_directory:
            continue  # skip directories
        source_file_path = path.name
        # Compute destination file path
        dest_file_path = source_file_path.replace(input_folder, output_folder, 1)

        source_file_client = file_system_client.get_file_client(source_file_path)
        dest_file_client = file_system_client.get_file_client(dest_file_path)

        # Read source file content
        download = source_file_client.download_file()
        file_data = download.readall()

        # Create destination directories if needed
        dest_dir_path = "/".join(dest_file_path.split("/")[:-1])
        if dest_dir_path:
            dir_client = file_system_client.get_directory_client(dest_dir_path)
            try:
                dir_client.create_directory()
            except Exception as e:
                if "already exists" not in str(e):
                    raise

        # Upload to destination (overwrite if exists)
        dest_file_client.upload_data(file_data, overwrite=True)
        print(f"Copied {source_file_path} -> {dest_file_path}")

create_powerbi_project(TEMPLATE_PATH, OUTPUT_PATH)