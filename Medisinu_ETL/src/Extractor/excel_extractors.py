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
    re_order_columns: bool = False,
    ignore_rows : Optional[int] = 0
) -> PandasDataFrame:  

    if logger:
        logger.info(f"Extracting data from {file_path}, sheet: {sheet_name}, columns: {columns}")
    
    try:
        if sheet_name is None:
            excel_file = pd.ExcelFile(file_path)
            sheet_name = excel_file.sheet_names[0]
            if logger:
                logger.info(f"No sheet specified, using first sheet: {sheet_name}")
        
        if re_order_columns and columns:
            df_full = read_excel(file_path, sheet_name=sheet_name, usecols=None, skiprows=ignore_rows)
            selected_columns = [df_full.columns[i] for i in columns]
            df = df_full[selected_columns]
            if logger:
                logger.info(f"Reordered columns: {selected_columns}")
        else:
            df = read_excel(file_path, sheet_name=sheet_name, usecols=columns, skiprows=ignore_rows)

        if isinstance(df, dict):
            if logger:
                logger.warning(f"Got dictionary instead of DataFrame, using first sheet")
            first_key = list(df.keys())[0]
            df = df[first_key]
        
        if not isinstance(df, PandasDataFrame):
            raise ValueError(f"Expected DataFrame but got {type(df)} for file {file_path}")
        
        if columns_titles:
            if len(columns_titles) > len(df.columns):
                columns_titles = columns_titles[:len(df.columns)]
            df.columns = columns_titles

        if logger:
            logger.info(f"Extracted {len(df)} rows from {file_path}")
            
        return df
        
    except Exception as e:
        if logger:
            logger.error(f"Error extracting data from {file_path}: {e}")
        raise e