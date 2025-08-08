from logging import Logger
import os
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
from pyspark.sql import DataFrame as SparkDataFrame
from pandas import DataFrame as PandasDataFrame
from pyspark.sql import SparkSession

from src.Extractor.excel_extractors import excel_dispatcher

def process_single_file(file_path: str, columns_index: Optional[List[int]], 
                       columns_name: Optional[List[str]], include_file_origin: bool, 
                       origin_column_name: str, logger: Optional[Logger], ignore_rows: int = 0) -> PandasDataFrame:
    
    try:
        df = excel_dispatcher(
            file_path=file_path,
            sheet_name=None,
            columns=columns_index,
            columns_titles=columns_name,
            re_order_columns=bool(columns_index),
            logger=logger,
            ignore_rows=ignore_rows
        )
        # Esta parte es para una transformación que se realiza despues en Ejecucion_PGP
        if include_file_origin:
            df[origin_column_name] = os.path.basename(file_path)
        
        if logger:
            logger.info(f"Successfully processed {file_path}: {len(df)} rows")
        
        return df
        
    except Exception as e:
        if logger:
            logger.error(f"Error processing file {file_path}: {e}")
        return PandasDataFrame()

def process_file_with_sheets(file_path: str, sheets: Dict[str, List[int]], 
                           columns_name: Optional[List[str]], include_file_origin: bool,
                           origin_column_name: str,  logger: Optional[Logger],ignore_rows: int = 0) -> PandasDataFrame:
    
    df_file = PandasDataFrame()
    
    for sheet_name, columns in sheets.items():
        try:
            df = excel_dispatcher(
                file_path=file_path,
                sheet_name=sheet_name,
                columns=columns,
                columns_titles=columns_name,  
                re_order_columns=True,      
                logger=logger,
                ignore_rows=ignore_rows
            )
            
            if include_file_origin:
                df[origin_column_name] = f"{os.path.basename(file_path)}_{sheet_name}"

            df_file = pd.concat([df_file, df], ignore_index=True)
            
            if logger:
                logger.info(f"Added {len(df)} rows from {file_path}:{sheet_name}")
                
        except Exception as e:
            if logger:
                logger.error(f"Error processing {file_path}:{sheet_name}: {e}")
            continue
    
    return df_file

def consolidate_excel_data(
    spark: SparkSession,
    file_paths: List[str],
    columns_name: Optional[List[str]] = None,
    columns_index: Optional[List[int]] = None,
    sheets: Optional[Dict[str, List[int]]] = None,
    logger: Optional[Logger] = None,
    include_file_origin: bool = False,
    origin_column_name: str = 'Default_Column',
    max_workers: int = 2,
    ignore_rows: int = 0
) -> SparkDataFrame:
   
    df_final = PandasDataFrame(columns=columns_name) if columns_name else PandasDataFrame()
    
    if logger:
        logger.info(f"Processing {len(file_paths)} files with {max_workers} workers")
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        if sheets is not None:
            futures = {
                executor.submit(
                    process_file_with_sheets, 
                    file_path, sheets, columns_name, include_file_origin, 
                    origin_column_name, logger, ignore_rows
                ): file_path for file_path in file_paths
            }
        else:
            futures = {
                executor.submit(
                    process_single_file, 
                    file_path, columns_index, columns_name, include_file_origin,
                    origin_column_name, logger, ignore_rows
                ): file_path for file_path in file_paths
            }
        
        for future in as_completed(futures):
            file_path = futures[future]
            try:
                df_result = future.result()
                if len(df_result) > 0:
                    df_final = pd.concat([df_final, df_result], ignore_index=True)
                    if logger:
                        logger.info(f"Consolidated {len(df_result)} rows from {file_path}")
                        
            except Exception as e:
                if logger:
                    logger.error(f"Failed to process {file_path}: {e}")
                continue
    
    if len(df_final) == 0:
        if logger:
            logger.warning("No data was consolidated - creating empty DataFrame")
        df_final = PandasDataFrame(columns=columns_name if columns_name else ['empty_column'])
        df_final.loc[0] = [None] * len(df_final.columns)
    
    if logger:
        logger.info(f"Final consolidated DataFrame has {len(df_final)} rows and columns: {df_final.columns.tolist()}")


        return spark.createDataFrame(df_final)