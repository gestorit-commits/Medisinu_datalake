from datetime import datetime
import logging 

from src.Core.spark_init import init_spark, SessionType
from src.File_detector.file_scanner import scan_files
from src.environment.vars import PGP_EJECUTION_DATA_SOURCE

from airflow.decorators import dag, task



def create_spark_session(work_flow_name: str, logger):

    """Helper function to create a Spark session with consistent configuration."""

    return init_spark(
        work_flow_name=work_flow_name,
        session_type=SessionType.LOCAL_FILES,
        logger=logger
    )

@dag(
    dag_id='Ejecucion_pgp',
    description = 'Dag to extract informations from excel and insert into a database',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2025, 1, 1),
    tags = ['PGP','database','excel']
)
def ejecucion_pgp_dag():
    """
    DAG to extract information from Excel files and insert it into a database.
    """
    logger = logging.getLogger(__name__)

    logger.info("Starting PGP execution DAG")

    @task
    def search_excel_files():
        """
        Task to extract data from Excel files and insert it into a database.
        """
        logger.info("Starting mapping to data sources")

        try:
            files = scan_files(PGP_EJECUTION_DATA_SOURCE, "xlsx")
            logger.info(f"Found {len(files)} Excel files in {PGP_EJECUTION_DATA_SOURCE}")
            
            if not files:
                raise FileNotFoundError("No Excel files found in the specified directory")

            for file in files:
                logger.info(f"Processing file: {file}")
                # Here you would add the logic to process each file
                # For example, reading the file and inserting data into the database
        except Exception as e:
            logger.error(f"Error during file scanning: {e}")
            raise

    @task
    def get_spark_session():
        """
        Task to initialize Spark session and verify connectivity.
        """
        logger.info("Initializing Spark Session")

        spark = create_spark_session("Ejecucion_PGP_test", logger)

        logger.info("Spark session initialized succesfully")

        test_df = spark.createDataFrame([(1, "test")], ["id", "value"])
        count = test_df.count()
        logger.info(f"Spark test successful - created DataFrame with {count} rows")

        spark.stop()
        return "Spark session verified successfully"

    @task 
    def unified_excel_files():
        """
        Task to unify Excel files into a single DataFrame.
        Args: 
            - files (List[str]): List of file paths to Excel files.
        Returns:
            - DataFrame: Unified DataFrame containing data from all Excel files.
        """




    
    spark_verification = get_spark_session()
    search_excel_files_task = search_excel_files()

    search_excel_files_task >> spark_verification

ejecucion_pgp = ejecucion_pgp_dag()


