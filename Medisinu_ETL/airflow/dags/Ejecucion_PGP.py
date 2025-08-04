from datetime import datetime
import logging
import os
from typing import List

from airflow.decorators import dag, task
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import count

from src.Core.spark_init import init_spark, SessionType
from src.Configs.Dags_config import EJECUCION_SHEETS, EJECUCION_COLUMN_NAMES, EJECUCION_MAP_COLUMN_EVENT
from src.File_detector.file_scanner import scan_files
from src.Consolidators.data_consolidator import consolidate_excel_data
from src.environment.vars import PGP_EJECUTION_DATA_SOURCE
from src.Utils.db_utils import coordinator
from src.Transformations.Utils.General_Transformations import assign_values_in_base_dict, extract_month_and_year


def create_spark_session(work_flow_name: str, logger):
    return init_spark(
        work_flow_name=work_flow_name,
        session_type=SessionType.LOCAL_FILES,
        logger=logger
    )


@dag(
    dag_id='Ejecucion_pgp',
    description='Extrae y unifica datos de Excel y los inserta en BD',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2025, 1, 1),
    tags=['PGP', 'excel']
)
def ejecucion_pgp_dag():
    logger = logging.getLogger(__name__)

    @task
    def search_excel_files() -> List[str]:
        logger.info("Searching for Excel files in %s", PGP_EJECUTION_DATA_SOURCE)
        files : List[str] = scan_files(PGP_EJECUTION_DATA_SOURCE, "xlsx")
        if not files:
            raise FileNotFoundError("No Excel files found in the specified path")
        logger.info("Found %d files", len(files))
        return files

    @task
    def unified_excel_files(files: List[str]) -> str:
        try:
            logger.info("Uniting Excel files")
            spark : SparkSession = create_spark_session("Ejecucion_PGP", logger)
            consolidated_df : SparkDataFrame = consolidate_excel_data(
                spark=spark,
                file_paths=files,
                columns_name=EJECUCION_COLUMN_NAMES,
                sheets=EJECUCION_SHEETS,
                logger=logger,
                include_file_origin=True,
                origin_column_name='EVENTO',
            )

            temp_dir : str = "/opt/medisinu_etl/data/temp"
            os.makedirs(temp_dir, exist_ok=True)

            logger.info("Saving consolidated DataFrame to temporary directory: %s", temp_dir)
            temp_file_path : str = f"{temp_dir}/ejecucion_consolidated.parquet"
            consolidated_df.coalesce(1).write.mode("overwrite").parquet(temp_file_path)


            logger.info("Consolidated DataFrame created with %d rows", consolidated_df.count())

            return temp_file_path
        except Exception as e:
            logger.error("Error during Excel file consolidation: %s", e)
            raise e
        finally:
            spark.stop()

    @task
    def data_transformation(temp_file_path: str) -> str:
        logger.info("Transforming data from %s", temp_file_path)
        spark : SparkSession = create_spark_session("Ejecucion_PGP", logger)
        try:
            df : SparkDataFrame = spark.read.parquet(temp_file_path)
            logger.info("Data loaded with %d rows", df.count())

            df = assign_values_in_base_dict(
                df = df,
                base_dict = EJECUCION_MAP_COLUMN_EVENT,
                column_name = 'EVENTO',
                logger = logger
            )

            

            temp_dir : str = "/opt/medisinu_etl/data/temp"
            os.makedirs(temp_dir, exist_ok=True) if not os.path.exists(temp_dir) else None
            temp_file_path = f"{temp_dir}/ejecucion_transformed.parquet"
            logger.info("Saving transformed DataFrame to %s", temp_file_path)

            df = extract_month_and_year(
                df = df,
                date_column= 'FECHA',
                month_column= 'MES',
                year_column= 'ANIO',
                logger=logger
            )

            df = df.groupBy(["MES", "CUP", "ANIO", "EVENTO"]).agg(count("*").alias("total"))



            df.coalesce(1).write.mode("overwrite").parquet(temp_file_path)

            return temp_file_path

        except Exception as e:
            logger.error("Error reading Parquet file: %s", e)
            raise e
        
    @task
    def coordinator_middleware(path:str) -> dict:
        """
        Middleware to coordinate the excecution of tasks and handle exceptions.
        """
        spark : SparkSession = create_spark_session("Ejecucion_PGP_Coordinator", logger)
        try:
            df : SparkDataFrame = spark.read.parquet(path)
            execution_config = coordinator(
                df = df,
                task_type="io_bound",
                logger=logger
            )
            logger.info("Coordinator function executed successfully")

            for key, value in execution_config.items():
                logger.info(f"{key}: {value}")

        except Exception as e:
            logger.error(f"Error in coordinator middleware: {e}")
            raise e
        finally:
            spark.stop()

        


    @task
    def insert_data_to_database(temp_file_path: str):
        pass


    files = search_excel_files()
    parquet_path = unified_excel_files(files)
    data_transformation_path = data_transformation(parquet_path)
    coorrdinator_function = coordinator_middleware(data_transformation_path)
    insert_data = insert_data_to_database(data_transformation_path)

    files >> parquet_path >> data_transformation_path >> coorrdinator_function >> insert_data


ejecucion_pgp = ejecucion_pgp_dag()