from azure.storage.blob import BlobServiceClient
import os
from environment.vars import BLOB_URL, CONTAINER
from logs.config import logger
from Exceptions.exc import UploadError  
from azure.core.exceptions import AzureError

def test_blob_connection():
    try:
        
        blob_service_client = BlobServiceClient.from_connection_string(BLOB_URL)

        
        containers = blob_service_client.list_containers()
        logger.info(f"Se ha conectado exitosamente a la base de datos de Azure")

        return True

    except AzureError as e:
        logger.error(f"Error al conectar a Azure{e}")
        return False

def upload_file(file):

    blob_service_client = BlobServiceClient.from_connection_string(BLOB_URL)
    container_client = blob_service_client.get_container_client(CONTAINER)

    with open(file, "rb") as data:
        blob_client = blob_service_client.get_blob_client(container=CONTAINER, blob=os.path.basename(file))
        blob_client.upload_blob(data, overwrite=True)

    logger.info(f"Archivo '{file}' subido correctamente a Blob Storage.")
    return True


