from typing import Optional, List, Dict, Union
from logging import Logger
import pandas as pd
from pandas import concat, read_excel, DataFrame as PandasDataFrame
from pyspark.sql import SparkSession, DataFrame as SparkDataFrame

def excel_dispatcher(
    file_path: str, 
    sheet_name: Optional[str] = None,
    columns: Optional[List[int]] = None,
    columns_titles: Optional[List[str]] = None,
    logger: Optional[Logger] = None,
    re_order_columns: bool = False
) -> PandasDataFrame:  
    """
    Extract data from an Excel file and return it as Pandas DataFrame.
    Args:
        file_path (str): Path to the Excel file.
        sheet_name (Optional[str]): Name of the sheet to extract data from.
        columns (Optional[List[int]]): List of column indices to select.
        columns_titles (Optional[List[str]]): List of column names to assign.
        logger (Optional[Logger]): Logger for logging messages.
        re_order_columns (bool): If True, reorder columns according to the order in 'columns' list.
    """

    if logger:
        logger.info(f"Extracting data from {file_path}, sheet: {sheet_name}, columns: {columns}")
    
    try:
        if re_order_columns and columns:
            df_full = read_excel(file_path, sheet_name=sheet_name)
            selected_columns = [df_full.columns[i] for i in columns]
            df = df_full[selected_columns]
        else:
            df = read_excel(file_path, sheet_name=sheet_name, usecols=columns)

        if columns_titles:
            df.columns = columns_titles

        if logger:
            logger.info(f"Extracted {len(df)} rows from {file_path}, sheet: {sheet_name}")
            
        return df  
        
    except Exception as e:
        if logger:
            logger.error(f"Error extracting data from {file_path}, sheet: {sheet_name}: {e}")
        raise e