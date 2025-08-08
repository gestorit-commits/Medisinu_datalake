from datetime import datetime
import logging
import os
from typing import List

from airflow.decorators import dag,task
from pyspark.sql import DataFrame as SparkDataFrame

from src.Core.spark_context import spark_session_manager
from src.Configs.Dags_config import INSTRUMENTO_COLS, INSTRUMENTO_INDEX_COLS
from src.Consolidators.data_consolidator import consolidate_excel_data
from src.environment.vars import PGP_INSTRUMENTO_DATA_SOURCE
from src.File_detector.file_scanner import scan_files
from src.Core.spark_init import SessionType



@dag(
    dag_id='Instrumento_pgp',
    description='DAG para procesar los archivos excel e insertarlos en la base de datos',
    schedule_interval = None,
    catchup = False,
    start_date=datetime(2025, 1, 1),
    tags=['instrumento', 'pgp']
)
def instrumento_pgp_dag():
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
        for path in PGP_INSTRUMENTO_DATA_SOURCE:
            Excels = []
            if not path.exists():
                logger.error(f"Path {path} does not exist")
                raise FileNotFoundError(f"Path {path} does not exist")
        
            else:
                logger.info(f"Path {path} exists, scanning for files")

                files : List[str] = scan_files(path, "xlsx")

                Excels.extend(files)

        if not Excels:
            raise FileNotFoundError("No PGP files found in the specified paths")
        logger.info(f"Found {len(Excels)} PGP files")
        return Excels
    
    @task
    def unified_excel_files(excel_files: List[str]) -> str:
        """
        Unifies the Excel files into a single file.
        
        Args:
            - excel_files (List[str]): List of Excel file paths.
            
        Returns:
            - str: Path to the unified Excel file.
        """
        try:
                
            logger.info("Unifying Excel files.")

            with spark_session_manager(work_flow_name='unify instrumento files',session_type = SessionType.LOCAL_FILES,
                                    logger=logger) as spark:
                consolidate_df : SparkDataFrame = consolidate_excel_data(
                    spark = spark,
                    file_paths=excel_files,
                    logger=logger,
                    columns_name=INSTRUMENTO_COLS,
                    columns_index=INSTRUMENTO_INDEX_COLS,
                    ignore_rows=6
                )


                temp_dir = "/opt/medisinu_etl/data/temp"
                os.makedirs(temp_dir, exist_ok=True)

                logger.info(f"Saving unified DataFrame to {temp_dir}/unified_instance")
                temp_file = f"{temp_dir}/Unified_Instrumento_PGP.parquet"
                consolidate_df.coalesce(1).write.mode("overwrite").parquet(temp_file)

                return temp_file
        except Exception as e:
            import traceback
            logger.error(f"Error unifying Excel files:{e}")
            logger.error(traceback.format_exc())
            raise e


    excel_files = extract_excel_paths()
    unify_file = unified_excel_files(excel_files)

    excel_files >> unify_file

instrumento_pgp =  instrumento_pgp_dag()