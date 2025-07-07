import polars as pl
import pandas as pd
from polars import DataFrame
from dotenv import load_dotenv
from sqlalchemy import create_engine
import pyodbc
import os
 
load_dotenv()
USER = os.getenv('USER')
PASSWORD = os.getenv('PASSWORD')
SERVER = os.getenv('SERVER')
DATABASE = os.getenv('DATABASE')
 
 
connection_string = (
    f"mssql+pyodbc://{USER}:{PASSWORD}@{SERVER}/{DATABASE}"
    "?driver=ODBC+Driver+18+for+SQL+Server"
)
 

def convert_numpy_types(df : pl.DataFrame) -> pl.DataFrame:
    """
    This function parse the pandas datatypes into numpy or python Native data types, for compatibility with sqlalchemy
    Args:
        df(Polars DataFrame)
    Returns:
        df(Polars DataFrame)
    """
    df_converted = df.clone()    
    for col in df_converted.columns:
        
        if df_converted[col].dtype == 'int64':
            df_converted[col] = df_converted[col].astype('Int64')  # Pandas nullable integer
            
        
        elif df_converted[col].dtype == 'float64':
            df_converted[col] = df_converted[col].astype('Float64')  # Pandas nullable float
            
        
        elif df_converted[col].dtype == 'bool':
            df_converted[col] = df_converted[col].astype('boolean')  # Pandas nullable boolean
            
        
        elif df_converted[col].dtype == 'object':
            df_converted[col] = df_converted[col].astype('string')
    
    return df_converted


def save_to_sql(df : pl.DataFrame):
    """
    Saves a Polars DataFrame to the SQL Server table 'gmd_instrumento_pgp'.

    This function first converts the input Polars DataFrame to ensure compatibility with SQLAlchemy,
    then saves it to the specified SQL Server table using the connection string from environment variables.

    Args:
        df (pl.DataFrame): The Polars DataFrame to be saved.

    Returns:
        None

    Raises:
        Prints an error message if the operation fails.
    """
    try:
        df_converted = convert_numpy_types(df)
        df_converted = df_converted.to_pandas() 
        engine = create_engine(connection_string)
        df_converted.to_sql(
            name='gmd_instrumento_pgp',
            con=engine,
            if_exists='append',
            index=False,
            method='multi',  
            chunksize=50
        )
        print(f"DataFrame successfully saved to table gmd_instrumento_pgp")
    except Exception as e:
        print(f"Error saving DataFrame: {e}")