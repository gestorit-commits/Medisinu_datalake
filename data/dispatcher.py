import time
import os
import sys
from concurrent.futures import ThreadPoolExecutor,as_completed

from data.extractor import table_data_extractor
from logs.config import logger
from environment.vars import URL_SQL,PROPERTIES

from pyspark.sql import DataFrame,SparkSession


def table_dispatcher(df_tables:DataFrame, spark_session:SparkSession) -> None:
    """
    Dispatches the extraction of data for each table in the DataFrame.
    Args:
        df_tables (DataFrame): DataFrame containing table names.
        spark_session (SparkSession): The Spark session to use for data extraction.
    """
    try:
        start_time = time.time()

        arr_tables = [row.TABLE_NAME for row in df_tables.collect()]

        max_workers = min(len(arr_tables), os.cpu_count() or 4, 8)

        logger.info(f"Starting data extraction for {len(arr_tables)} with {max_workers} treads.")

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures_to_table = {
                executor.submit(table_data_extractor,spark_session,table_name): table_name
                for table_name in arr_tables
            }

        completed_tasks = 0
        failed_tasks = 0

        for future in as_completed(futures_to_table):
            table_name = futures_to_table[future]
            try:
                future.result()
                completed_tasks += 1
                logger.info(f"Data extraction completed for {table_name}")
            except Exception as e:
                failed_tasks += 1
                logger.error(f"An error occurred while extracting data for {table_name}: {e}")

        end_time = time.time()
        logger.info(f"Data extraction completed {end_time-start_time:.2f} seconds for {len(arr_tables)} tables.")
        logger.info(f"Completed tasks: {completed_tasks}, Failed tasks:{failed_tasks}")
    except KeyboardInterrupt as ki:
        logger.info('Execution terminated by the user')
        sys.exit()

    end_time = time.time()
    logger.info(f"Data extraction completed in {end_time - start_time:.2f} seconds for {len(arr_tables)} tables.")
    logger.info(f"Completed tasks: {completed_tasks}, Failed tasks: {failed_tasks}")

def collect_tables(spark_session:SparkSession) -> None:
    """
    Collects the names of tables from the SQL database and dispatches their data extraction.
    Args:
        spark_session (SparkSession): The Spark session to use for data extraction.
    """
    try:
        logger.info("Fetching tables from the database")
        df = spark_session.read.jdbc(
            url = URL_SQL,
            table="(SELECT *  FROM information_schema.tables WHERE TABLE_SCHEMA = 'dbo' AND TABLE_TYPE = 'BASE TABLE') AS lista_tablas",
            properties = PROPERTIES
        )
        
        logger.info(f"Found {df.count()} tables in the database")

        table_dispatcher(df,spark_session)
    except Exception as e:
        logger.error(f"An error occurred while fetching tables: {e}")


