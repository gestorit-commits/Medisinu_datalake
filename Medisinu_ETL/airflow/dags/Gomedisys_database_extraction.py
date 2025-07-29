from datetime import datetime, timedelta
import logging
import sys




SRC_PATH = "/home/adminMedisinu/Medisinu/BC1_Datalake_Gomedisys_Enterprise_Renal/Medisinu_ETL"

if SRC_PATH not in sys.path:
    sys.path.append(SRC_PATH)

from airflow.decorators import dag, task

from src.Core.spark_init import init_spark, SessionType
from src.Extractor.db_extractors import collect_table_names_simple
from src.environment.vars import ensure_environment

def create_spark_session(work_flow_name: str, logger):
    """
    Helper function to create a Spark session with consistent configuration.
    """
    ACCOUNT, KEY = ensure_environment()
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

    logger = logging.getLogger(__name__)

    logger.info("Starting Gomedisys database extraction DAG")

    @task
    def get_spark_session():
        """
        Task to initialize Spark session and verify connectivity.
        """
        logger.info("Initializing Spark session")
        
        spark = create_spark_session("Gomedisys_database_extraction_test", logger)
        logger.info("Spark session initialized successfully")
        
        
        test_df = spark.createDataFrame([(1, "test")], ["id", "value"])
        count = test_df.count()
        logger.info(f"Spark test successful - created DataFrame with {count} rows")
        
        
        spark.stop()
        return "Spark session verified successfully"
    
    @task
    def extract_table_names():
        """
        Task to extract data from Gomedisys database.
        """
        logger.info("Extracting data from Gomedisys database")
        
        
        spark = create_spark_session("Gomedisys_database_extraction_extract", logger)
        
        try:
            
            table_names = collect_table_names_simple(spark, logger)
            logger.info(f"Found {len(table_names)} tables: {table_names[:5]}{'...' if len(table_names) > 5 else ''}")
            
            logger.info("Data extraction completed")
            result = f"Found {len(table_names)} tables successfully"
            
        finally:
            
            spark.stop()
            logger.info("Spark session closed")
            
        return result
    


    spark_verification = get_spark_session()
    table_name_extraction = extract_table_names()


    spark_verification >> table_name_extraction

gomedisys_dag = gomedisys_database_extractor()


