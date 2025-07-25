from datetime import datetime, timedelta
import logging
import sys
import os



SRC_PATH = "/home/adminMedisinu/Medisinu/BC1_Datalake_Gomedisys_Enterprise_Renal/Medisinu_ETL"

if SRC_PATH not in sys.path:
    sys.path.append(SRC_PATH)

print(f"📁 Archivo actual: {__file__}")
print(f"📁 Directorio actual: {os.path.dirname(__file__)}")
print(f"📁 Project root: {SRC_PATH}")
print(f"📁 Directorio src esperado: {os.path.join(SRC_PATH, 'src')}")
print(f"📁 ¿Existe src?: {os.path.exists(os.path.join(SRC_PATH,'src'))}")
print(f"📁 Python path: {sys.path[:3]}")

from airflow.decorators import dag, task

from src.Core.spark_init import init_spark, SessionType
from src.environment.vars import ACCOUNT,KEY




@dag(
    dag_id = 'Gomedisys_database_extraction',
    description= 'Gomedisys database extraction DAG',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2025, 1, 1),
    tags = ['Gomedisys','database','parquet','blob_storage']
)
def gomedisys_database_extractor():
    """

    Dag to extract data from Gomedysis database and store it in Azure Blob Storage as Parquet files.
    
    """

    logger = logging.getLogger(__name__)

    logger.info("Starting Gomedisys database extraction DAG")

    @task
    def get_spark_session():
        """
        Task to initialize Spark session.
        """
        logger.info("Initializing Spark session")
        logger.info(f"Using ACCOUNT: {ACCOUNT} and KEY: {KEY}")
        spark = init_spark(
            work_flow_name="Gomedisys_database_extraction",
            session_type=SessionType.BLOB_STORAGE,
            blob_account=ACCOUNT,
            blob_key=KEY,
            logger=logger
        )

        logger.info("Spark session initialized successfully")
        return spark
    
    @task
    def extract_data(spark):
        """
        Task to extract data from Gomedisys database.
        """
        logger.info("Extracting data from Gomedisys database")
        

        logger.info("Data extraction completed")
        return "Data extracted successfully"
    

    spark_sesion = get_spark_session()
    extract_task = extract_data(spark=spark_sesion)

    spark_sesion >> extract_task

gomedisys_dag = gomedisys_database_extractor()


