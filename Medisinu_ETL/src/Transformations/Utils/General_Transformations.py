from logging import Logger
from typing import Dict, List, Optional
from functools import reduce

from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.Configs.Dictionaries import MAP_MONTHS
  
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

@F.udf(returnType=StringType())
def extract_month(month_number: int) -> str:
    """
    Assign a month name based on the month number.
    Args:
        - month_number (int): Month number (1-12).
    Returns:
        - str: Month name corresponding to the month number.
    """
    return MAP_MONTHS.get(month_number, 'UNKNOWN')

@F.udf(returnType=StringType())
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
        df = df.withColumn(month_column, extract_month(F.month(df[date_column])))
    
    if year_column:
        if logger:
            logger.info(f"Extracting year from column '{date_column}' and storing in '{year_column}'")
        df = df.withColumn(year_column, extract_year(F.year(df[date_column])))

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
            F.date_format(
                F.to_timestamp(F.col(req_col), format),
                "dd-MM-yyyy HH:mm:ss"
            )
        )

    return df


def assign_values_dictionary_based(
    df: SparkDataFrame,
    new_column: str,
    col_compare: str,
    Dictionary: Dict[str, str],
    logger: Optional[Logger] = None
) -> SparkDataFrame:

    if col_compare not in df.columns:
        raise ValueError(f"Column '{col_compare}' does not exist in the DataFrame.")

    if logger:
        logger.info(f"Starting dictionary assignment on '{col_compare}' -> '{new_column}'")

    
    case_expr = None
    for key, value in Dictionary.items():
        condition = F.col(col_compare) == F.lit(key)
        if case_expr is None:
            case_expr = F.when(condition, F.lit(value))
        else:
            case_expr = case_expr.when(condition, F.lit(value))

    
    case_expr = case_expr.otherwise(F.lit("OTRO"))

    df = df.withColumn(new_column, case_expr)

    if logger:
        logger.info("Final distribution for column '%s':" % new_column)
        df.groupBy(new_column).count().show(truncate=False)

    return df


def partial_assignation(
        df:SparkDataFrame,
        new_column:str,
        col_compare:str,
        Partial_List:List[str],
        logger:Optional[Logger]
):
    condition = reduce(
        lambda acc, x: acc | F.col(col_compare).contains(x),
        Partial_List,
        F.lit(True)
    )
    df = df.withColumn(
        new_column,
        F.when(condition, F.lit("Imageneología"))
    )

    return df