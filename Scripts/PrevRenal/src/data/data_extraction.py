from polars import DataFrame, read_excel
from polars import col
import polars as pl
 
from src.configuration.schema_simple import schema_prev_renal, convert_date_columns
 
def read_file(path: str) -> DataFrame:
    """
    Reads an Excel file and applies a predefined schema to it.
    Args:
        path (str): Path to the Excel file
    Returns:
        DataFrame: DataFrame with the schema applied
    """
    try:
        print(f"Reading file: {path}")
       
        df = read_excel(
            path,
            engine='calamine'
        )
 
        if 'SATURACION DE OXIGENO' not in df.columns:
            df = df.with_columns(pl.lit(None).alias('SATURACION DE OXIGENO'))
 
        print(f"File {path} loaded with shape: {df.shape}")
 
 
        columns_to_cast = []
       
        for col_name, dtype in schema_prev_renal.items():
            if col_name in df.columns:
                try:
                    columns_to_cast.append(col(col_name).cast(dtype, strict=False))
                except Exception as e:
                    print(f"Warning: Could not cast column {col_name} to {dtype}: {e}")
                   
                    columns_to_cast.append(col(col_name).cast(pl.Utf8))
       
        if columns_to_cast:
            df = df.with_columns(columns_to_cast)
       
       
        df = convert_date_columns(df)
       
        print(f"Schema applied to file: {path}")
        return df
       
    except Exception as e:
        print(f"Error reading file {path}: {e}")
        return pl.DataFrame()
 