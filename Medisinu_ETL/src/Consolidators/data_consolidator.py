from typing import List

from pyspark.sql import DataFrame,SparkSession


def consolidate_excel__data(Path_Files : List[str], spark:SparkSession) -> DataFrame:
    """
    Consolidates data from multiple Excel files into a single Dataframe.
    Args:
        - Path_Files (List[str]): List of file paths to Excel files.
        - spark (SparkSession): Spark session to use for data processing.
    Returns:
        - DataFrame: Consolidated DataFrame containing data from all Excel files.
    """

    try:
        pass

    except Exception as e:
        raise RuntimeError(f"Error consolidating data: {e}")
