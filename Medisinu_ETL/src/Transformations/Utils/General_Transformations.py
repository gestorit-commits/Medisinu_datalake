from logging import Logger
from typing import Dict, List, Optional

from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import udf,month,year,date_format,to_timestamp,col
from pyspark.sql.types import StringType

from Medisinu_ETL.src.Configs.Dictionaries import MAP_MONTHS

def assign_values_in_base_dict(
    df: SparkDataFrame,
    base_dict: Dict[any, any],
    column_name: str,
    logger: Optional[Logger]
) -> SparkDataFrame:
    """
    Assigns values from a DataFrame column based on a Dictionary using replace().

    Args:
        - df (SparkDataFrame): Input DataFrame.
        - base_dict (Dict[any, any]): Dictionary with values to assign.
        - column_name (str): Name of the column to be modified.
        - logger (Optional[Logger]): Logger object for logging messages.
    Returns:
        - SparkDataFrame: DataFrame with the specified column modified.
    """

    if column_name not in df.columns:
        raise ValueError(f"Column '{column_name}' does not exist in the DataFrame.")
    
    
    df = df.replace(base_dict, subset=[column_name])
    
    if logger:
        logger.info(f"Column '{column_name}' has been assigned values based on the provided dictionary.")
        
        df.select(column_name).distinct().show(10)

    return df

@udf(returnType=StringType())
def extract_month(month_number: int) -> str:
    """
    Assign a month name based on the month number.
    Args:
        - month_number (int): Month number (1-12).
    Returns:
        - str: Month name corresponding to the month number.
    """
    return MAP_MONTHS.get(month_number, 'UNKNOWN')

@udf(returnType=StringType())
def extract_year(year: int) -> str:
    """
    Extracts the year from a date string.
    Args:
        - date_str (str): Date string in the format 'YYYY-MM-DD'.
    Returns:
        - str: Year extracted from the date string.
    """
    return year




def extract_month_and_year(
    df: SparkDataFrame,
    date_column: str,
    month_column: Optional[str] = None,
    year_column: Optional[str] = None,
    logger: Optional[Logger] = None
):
    """
    Extract month and year from a data column and add them as new columns.
    Args:
        - df (SparkDataFrame): Input DataFrame.
        - date_column (str): Name of the column containing date values.
        - month_column (Optional[str]): Name of the column to store month values.
        - year_column (Optional[str]): Name of the column to store year values.
        - logger (Optional[Logger]): Logger object for logging messages.
    """
    if date_column not in df.columns:
        raise ValueError(f"Columns '{date_column}' does not exist in the DataFrame.")
    
    if month_column:
        if logger:
            logger.info(f"Extracting month from column '{date_column}' and storing in '{month_column}'")
        df = df.withColumn(month_column, extract_month(month(df[date_column])))
    
    if year_column:
        if logger:
            logger.info(f"Extracting year from column '{date_column}' and storing in '{year_column}'")
        df = df.withColumn(year_column, extract_year(year(df[date_column])))

    return df



def date_transformations(
    df: SparkDataFrame,
    date_columns: List[str]
): 
    if not isinstance(df, SparkDataFrame):
        raise TypeError("Input must be a Spark DataFrame.")

    if not date_columns:
        raise ValueError("No date columns provided.")

    missing_columns = [col for col in date_columns if col not in df.columns]
    if missing_columns:
        raise ValueError(f"Columns {missing_columns} do not exist in the DataFrame. Available: {df.columns}")

    if len(date_columns) == 0:
        raise ValueError("No date columns provided.")

    format = "dd/MM/yyyy hh:mm a"

    for req_col in date_columns:
        df = df.withColumn(
            req_col,
            date_format(
                to_timestamp(col(req_col), format),
                "dd-MM-yyyy HH:mm:ss"
            )
        )

    return df



    
