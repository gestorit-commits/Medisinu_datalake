from datetime import datetime
import logging
from typing import List

from airflow.decorators import dag,task
from pyspark.sql import DataFrame as SparkDataFrame

from src.Core.spark_context import spark_session_manager
from src.Core.spark_init import SessionType


@dag(
    dag_id='Instrumento_pgp',
    description='DAG para procesar los archivos excel e insertarlos en la base de datos',
    schedule_interval = None,
    catchup = False,
    start_date=datetime(2025, 1, 1),
    tags=['instrumento', 'pgp']
)
def intrumento_pgp_dag():
    """
    DAG to process PGP files and insert them into the database.
    """ 
    logger = logging.getLogger('Instrumento_PGP')

    @task
    def extract_excel_paths() -> List[str]:
        """
        Extracts the PGP file paths from the specified path.

        Returns:
            List[str]: The path to the PGP files.
        """

        logger.info("Searching for PGP files in the path")