
from typing import Optional,Dict, Any
from logging import Logger

from pyspark.sql import SparkSession

def partition_by_rows(n_rows : int) -> int:
    """
    Function to determine the number of partitions based on the number of rows.
    Args:
        - n_rows (int):The number of rows to partition.
    Returns:
        - int: The number of partitions to use.
    """
    SMALL_TABLE = 100_000
    LARGE_TABLE = 5_000_000

    if n_rows <= SMALL_TABLE:
        return 1
    elif n_rows <= LARGE_TABLE:
        return 4
    else:
        return 8


def insert_database_into_blob(spark:SparkSession, table_name:str, blob_path:str,url:str,properties : Dict[str,Any], logger:Optional[Logger]) -> None:
    """
    Inserts a database in parquet format into Azure Blob Storage.
    Args:
        - spark (SparkSession): The Spark session to use.
        - table_name (str): The name of the table to insert.
        - blob_path (str): The path to the Azure Blob Storage container.
    """
    try:
        if logger:
            logger.info(f"Extracting data from table {table_name}")

        df = spark.read.format("jdbc").options(
            url=url,
            dbtable=table_name,
            **properties
        ).load()

        partitions = partition_by_rows(df.count())
        

        if logger:
            logger.info(f"Data extracted from table {table_name} with {df.count()} rows, partitioning into {partitions} partitions")

        if partitions == 1:
            df.coalesce(1) \
            .write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(blob_path)
        else:
            df.repartition(partitions) \
            .write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(blob_path)

        logger.info(f"Data from table {table_name} inserted into Azure Blob Storage at {blob_path}")



    except Exception as e:
        if logger:
            logger.error(f"An error occurred while extracting data from table {table_name}: {e}")
        raise e


def test_connection_to_blob(spark_session: SparkSession, blob_url :str , logger : Optional[Logger]) -> bool:
    """
    Tests the connection to Azure Blob Storage.
    
    Args:
        - spark_session (SparkSession): The Spark session to use.
        - blob_url (str): The URL of the Azure Blob Storage container.
        - logger (Optional[Logger]): Logger for logging messages.
    """
    if logger:
            logger.info("Testing connection to Azure Blob Storage")
    
    try:
        test_data = [(1, "ping_test")]
        test_df = spark_session.createDataFrame(test_data, ["id", "message"])

        test_path = f"{blob_url}/test"
        test_df.write.mode("overwrite").parquet(test_path)

        read_df = spark_session.read.parquet(test_path)
        count = read_df.count()

        if logger:
            logger.info(f"Connection to Azure Blob Storage successful. Test DataFrame contains {count} rows")

        return True
        
    except Exception as e:
        if logger:
            logger.error(f"An error occurred while testing connection to Azure Blob Storage: {e}")
        raise e
