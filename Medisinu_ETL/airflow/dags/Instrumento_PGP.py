from datetime import datetime
import logging
import os
from typing import List

from airflow.decorators import dag,task
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import functions as F

from src.Core.spark_context import spark_session_manager
from src.Configs.Dictionaries import INSTRUMENTO_COLS, INSTRUMENTO_INDEX_COLS, CONTRACT_DICTIONARY, IMAGENEOLOGIA_SERVICES
from src.Consolidators.data_consolidator import consolidate_excel_data
from src.environment.vars import PGP_INSTRUMENTO_DATA_SOURCE
from src.File_detector.file_scanner import scan_files
from src.Core.spark_init import SessionType
from src.Transformations.Utils.General_Transformations import date_transformations,assign_values_dictionary_based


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
        Excels = []
        for path in PGP_INSTRUMENTO_DATA_SOURCE:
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

    @task
    def data_transformations(temp_file_path: str) -> str:
        logger.info("Extracting data from parquet")
        temp_dir = "/opt/medisinu_etl/data/temp"
        os.makedirs(temp_dir, exist_ok=True)
        temp_transformed_path = f"{temp_dir}/instrumento_transformed.parquet"

        with spark_session_manager(
            work_flow_name='transform instrumento', 
            session_type=SessionType.LOCAL_FILES,
            logger=logger
        ) as spark:
            try:
                df = spark.read.parquet(temp_file_path)
                logger.info(f"Data extracted from parquet successfully, rows {df.count()}")

                logger.info("-----------TRANSFORMATIONS--------------")

                logger.info(f"Adding ESTADO CITA 1 to dataframe")

                # Crear la columna estado cita 1 con el valor de agendado
                df = df.withColumn("ESTADO CITA 1",F.lit("AGENDADO"))

                logger.info(f"Adding ESTADO CITA 2 to dataframe")
                # Crear la columna estado cita 2 en base a la columna de Atendido
                df = df.withColumn("ESTADO CITA 2",
                F.when(F.col("Atendido").isNull(), F.lit("Inasistente"))
                .when(F.isnan(F.col("Atendido")), F.lit("Inasistente"))  
                .otherwise(F.lit("Asistente"))
                )

                logger.info(f"Formating dates to dd-MM-yyyy HH:mm:ss")
                # Poner como timestamp y 24 horas las fechas
                df = date_transformations(
                    df = df,
                    date_columns = ['Fecha cita', 'Fecha Asignación', 'Atendido']
                )

                logger.info(f"Adding NOMBRE CONTRATO to dataframe")
                df = assign_values_dictionary_based(
                    df=df,
                    new_column="NOMBRE CONTRATO",
                    col_compare="Sede",
                    Dictionary=CONTRACT_DICTIONARY,
                    logger=logger
                )

                logger.info("Saving transformed data")

                df.coalesce(1) \
                .write \
                .mode("overwrite") \
                .parquet(temp_transformed_path)

                logger.info(f"Transformed data saved to {temp_transformed_path}")
                return temp_transformed_path

            except Exception as e:
                logger.error(f"Error transforming data: {e}")
                raise e

    @task
    def insertion_to_db(transformed_file_path : str):
        pass

    #excel_files = extract_excel_paths()
    #unify_file = unified_excel_files(excel_files)
    transformed_data = data_transformations(temp_file_path="/opt/medisinu_etl/data/temp/Unified_Instrumento_PGP.parquet")
    #database_insertion = insertion_to_db(transformed_file_path="")


    transformed_data
    #excel_files >> unify_file>> transformed_data
    #  >> database_insertion


instrumento_pgp =  instrumento_pgp_dag()