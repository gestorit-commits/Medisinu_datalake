from datetime import datetime
from typing import List
import logging
from logging import Logger
import sys
from concurrent.futures import ThreadPoolExecutor,Future




SRC_PATH = "/home/adminMedisinu/Medisinu/BC1_Datalake_Gomedisys_Enterprise_Renal/Medisinu_ETL"

if SRC_PATH not in sys.path:
    sys.path.append(SRC_PATH)

from airflow.decorators import dag, task
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame as SparkDataFrame

from src.Core.spark_init import init_spark, SessionType
from src.Extractor.db_extractors import collect_table_names_simple
from src.environment.vars import ensure_environment,get_blob_url, GOM_PROPERTIES
from src.Utils.db_utils import calculate_workers
from src.Utils.microsoft_utils import insert_database_into_blob, test_connection_to_blob

def create_spark_session(work_flow_name: str, logger):
    """
    Helper function to create a Spark session with consistent configuration.
    """
    ACCOUNT: str
    KEY: str
    GOMURL: str
    ACCOUNT, KEY, GOMURL = ensure_environment()
    return init_spark(
        work_flow_name=work_flow_name,
        session_type=SessionType.BLOB_STORAGE,
        blob_account=ACCOUNT,
        blob_key=KEY,
        logger=logger
    )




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

    logger : Logger = logging.getLogger(__name__)

    logger.info("Starting Gomedisys database extraction DAG")

    @task
    def get_spark_session():
        """
        Task to initialize Spark session and verify connectivity.
        """
        logger.info("Initializing Spark session")
        
        spark : SparkSession = create_spark_session("Gomedisys_database_extraction_test", logger)
        logger.info("Spark session initialized successfully")


        test_df : SparkDataFrame = spark.createDataFrame([(1, "test")], ["id", "value"])
        count : int = test_df.count()
        logger.info(f"Spark test successful - created DataFrame with {count} rows")
        
        
        spark.stop()
        return "Spark session verified successfully"
    
    @task
    def extract_table_names():
        """
        Task to extract data from Gomedisys database.
        """
        logger.info("Extracting data from Gomedisys database")
        
        
        spark : SparkSession = create_spark_session("Gomedisys_database_extraction_extract", logger)
        
        try:

            all_table_names : List[str] = collect_table_names_simple(spark, logger)
            table_names : List[str] = all_table_names[:2]
            logger.info(f"Found {len(table_names)} tables: {table_names[:5]}{'...' if len(table_names) > 5 else ''}")
            
            logger.info("Data extraction completed")
            logger.info(f"Found {len(table_names)} tables successfully")

        finally:
            
            spark.stop()
            logger.info("Spark session closed")
            
        return table_names
    
    @task
    def insertion_to_blob_storage(table_names : List[str]) -> None:
        """
        Task to insert extracted data into Azure Blob Storage.
        Args:
            - table_names (List[str]) : List of table names to insert into Blob Storage.
        """
        logger.info("inserting data into Azure Blob Storage")
        spark : SparkSession = create_spark_session("Gomedisys_database_extraction_insert", logger)


        ACCOUNT, KEY, GOMURL = ensure_environment()
        spark.conf.set(f"fs.azure.account.key.{ACCOUNT}.blob.core.windows.net", KEY)
        
        url : str = get_blob_url()
        test_connection_to_blob(spark,url,logger)

        max_workers : int = calculate_workers(task_type="io_bound")
        logger.info(f"Using {max_workers} workers for {len(table_names)} tables")
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            
            futures = []
            
            for table_name in table_names:

                future : Future = executor.submit(
                    insert_database_into_blob,
                    spark=spark,
                    table_name=table_name,
                    url=GOMURL,
                    blob_path=f"{url}/{table_name}",
                    properties=GOM_PROPERTIES,  
                    logger=logger
                )
                futures.append(future)
            
            for i, future in enumerate(futures):
                try:
                    result : str= future.result()
                    logger.info(f"Table {table_names[i]} processing completed: {result}")
                except Exception as e:
                    logger.error(f"Error processing table {table_names[i]}: {str(e)}")
                    raise e
        
        spark.stop()
        logger.info("Data insertion completed successfully")
        return "Data insertion to Blob Storage completed successfully"


    spark_verification = get_spark_session()
    table_name_extraction = extract_table_names()
    insertion = insertion_to_blob_storage(table_name_extraction)


    spark_verification >> table_name_extraction >> insertion

gomedisys_dag = gomedisys_database_extractor()


