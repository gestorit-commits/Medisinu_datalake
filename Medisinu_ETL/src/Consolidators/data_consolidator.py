from logging import Logger
import os
from typing import List, Dict, Optional


from pyspark.sql import DataFrame as SparkDataFrame
from pandas import DataFrame as PandasDataFrame
import pandas as pd
from pyspark.sql import SparkSession

from src.Extractor.excel_extractors import excel_dispatcher

def consolidate_excel_data(
    spark: SparkSession,
    file_paths: List[str],
    columns_name: List[str],
    columns_index: Optional[List[int]] = None,
    sheets: Optional[Dict[str, List[int]]] = None,
    logger: Optional[Logger] = None,
    include_file_origin: bool = False,
    origin_column_name: str = 'Default_Column'
) -> SparkDataFrame:
    """
    Consolidates data from multiple Excel files into a single DataFrame.

    Args:
        spark (SparkSession): The Spark session to use for DataFrame operations.
        file_paths (List[str]): List of file paths to the Excel files.
        columns_name (List[str]): List of column names for the final DataFrame.
        columns_index (Optional[List[int]]): List of column indices to select.
        sheets (Optional[Dict[str, List[int]]]): Dictionary mapping sheet names to column indices.
        logger (Optional[Logger]): Logger for logging messages.

    Returns:
        SparkDataFrame: A consolidated DataFrame containing data from all specified sheets and columns.
    """
   
    df_final = PandasDataFrame(columns=columns_name)
    
    if logger:
        logger.info(f"Processing {len(file_paths)} files with sheets: {sheets}")
    
    
    for file_path in file_paths:
        if sheets is not None:
            
            for sheet_name, columns in sheets.items():
                try:
                    df = excel_dispatcher(
                        file_path=file_path,
                        sheet_name=sheet_name,
                        columns=columns,
                        columns_titles=columns_name,  
                        re_order_columns=True,      
                        logger=logger
                    )
                    if include_file_origin:
                        df[origin_column_name] = os.path.basename(file_path)

                    df_final = pd.concat([df_final, df], ignore_index=True)
                    
                    if logger:
                        logger.info(f"Added {len(df)} rows from {file_path}:{sheet_name}")
                        
                except Exception as e:
                    if logger:
                        logger.error(f"Error processing {file_path}:{sheet_name}: {e}")
                    raise e
        else:
            
            try:
                df = excel_dispatcher(
                    file_path=file_path,
                    columns=columns_index,
                    columns_titles=columns_name,
                    re_order_columns=True,
                    logger=logger
                )
                df_final = pd.concat([df_final, df], ignore_index=True)
                
                if logger:
                    logger.info(f"Added {len(df)} rows from {file_path}")
                    
            except Exception as e:
                if logger:
                    logger.error(f"Error processing {file_path}: {e}")
                raise e
    
    if logger:
        logger.info(f"Final consolidated DataFrame has {len(df_final)} rows and columns: {df_final.columns.tolist()}")
    

    return spark.createDataFrame(df_final)