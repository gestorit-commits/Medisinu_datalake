from pyspark.sql import SparkSession

from environment.vars  import PROPERTIES,URL_SQL,DOCKER_PARQUET_PATH,BLOB_PATH
from logs.config import logger


def counter_dispatcher(n_rows:int) -> int:
    """
    Determines the number of partitions based on the number of rows in a table.

    Args:
        n_rows (int): The number of rows in the table.
    
    Returns:
        int: The number of partitions to use for writing the table data.
    """

    SMALL_TABLE = 100_000
    LARGE_TABLE = 5_000_000

    if n_rows <= SMALL_TABLE:
        return 1
    
    elif n_rows <= LARGE_TABLE:
        return 4

    else:
        return 8


def table_data_extractor(spark_session:SparkSession, table_name:str) -> None:
    """
    Extracts data from a specified table in a SQL database using Spark.
    Writes the data to blob storage in Parquet format via WASBS.

    Args:
        spark_session (SparkSession): The Spark session to use for data extraction.
        table_name (str): The name of the table to extract data from.
    """
    try:
        logger.info(f"Extracting data from {table_name}")
        df = spark_session.read.jdbc(
            url = URL_SQL,
            table = table_name,
            properties = PROPERTIES
        )



        logger.info(f"Data extracted from {table_name}")

        path = f"{BLOB_PATH}{table_name}"

        partitions = counter_dispatcher(df.count())

        if partitions == 1:
            df.coalesce(1) \
            .write \
            .mode("overwrite") \
            .option("compression","snappy") \
            .parquet(path)
        else:
            df.repartition(partitions) \
            .write \
            .mode("overwrite") \
            .option("compression","snappy") \
            .parquet(path)

        logger.info(f"Data saved to blob storage with {partitions} partitions for table {table_name}")

        logger.info(f"Data saved from {table_name} to blob storage")

    except Exception as e:
        logger.error(f"Error extracting {table_name}: {e}")