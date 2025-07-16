import polars as pl
from src.configuration.schema_simple import rename_columns_for_sql, schema_prev_renal
 
def read_file(path: str) -> pl.DataFrame:
    """
    Reads an Excel file and returns a Polars DataFrame.
    Args:
        path (str): Path to the Excel file.
        log_details (bool): If True, logs details about column lengths and potential issues.
    Reads an Excel file and applies a predefined schema to it.
    Returns:
        pl.DataFrame: The loaded and processed DataFrame.
    """
    try:  
        df = pl.read_excel(path, engine='calamine')
       
        if 'SATURACION DE OXIGENO' not in df.columns:
            df = df.with_columns(pl.lit(None).alias('SATURACION DE OXIGENO'))
       
        print(f"File {path} loaded with shape: {df.shape}")
               
        df = rename_columns_for_sql(df)
       
        columns_to_cast = []
        for col_name, dtype in schema_prev_renal.items():
            if col_name in df.columns:
                try:
                    columns_to_cast.append(pl.col(col_name).cast(dtype, strict=False))
                except Exception as e:
                    print(f"Warning: Could not cast column {col_name} to {dtype}: {e}")
                    columns_to_cast.append(pl.col(col_name).cast(pl.Utf8))
       
        if columns_to_cast:
            df = df.with_columns(columns_to_cast)
               
        return df
       
    except Exception as e:
        print(f"Error reading file {path}: {e}")
        return pl.DataFrame()
 
 