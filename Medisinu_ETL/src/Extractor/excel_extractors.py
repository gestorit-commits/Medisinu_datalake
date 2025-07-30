from typing import Optional
from polars import List
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

def extract_excel_files(spark:SparkSession, file_path:str, index_cols:List[int], cols_name:Optional[List[str]] = None) -> DataFrame:
    """
    Extracts data from an Excel file into a Spark DataFrame.
    
    Args:
        - spark (SparkSession): The Spark session to use for data processing.
        - file_path (str): The path to the Excel file.
        - index_cols (Optional[List[int]]): List of column indices to use as index.
        - cols_name (Optional[List[str]]): List of column names to use.
        
    Returns:
        - DataFrame: A Spark DataFrame containing the data from the Excel file.
    """
    pass
