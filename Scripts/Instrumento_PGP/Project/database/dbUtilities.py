import polars as pl
import pandas as pd
from sqlalchemy.pool import NullPool
from dotenv import load_dotenv
from sqlalchemy import create_engine
import time
import os
from typing import List
import sys
from concurrent.futures import ThreadPoolExecutor
 
load_dotenv()
USER = os.getenv('USER')
PASSWORD = os.getenv('PASSWORD')
SERVER = os.getenv('SERVER')
DATABASE = os.getenv('DATABASE')
TABLE = os.getenv('TABLE',)
 
 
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
            df_converted[col] = df_converted[col].astype('Int64')  
            
        
        elif df_converted[col].dtype == 'float64':
            df_converted[col] = df_converted[col].astype('Float64')  
            
        
        elif df_converted[col].dtype == 'bool':
            df_converted[col] = df_converted[col].astype('boolean')  
            
        
        elif df_converted[col].dtype == 'object':
            df_converted[col] = df_converted[col].astype('string')
    
    return df_converted

def insert_chunk(chunk : pd.DataFrame) -> None:
    """
    Inserts a chunk of data from a Pandas Dataframe into the SQL Server table
    Args:
        df (pd.DataFrame): The Pandas DataFrame containing the data to be inserted.
    Returns:
        None
    """
    try:
        engine = create_engine(connection_string,poolclass=NullPool)
 
        chunk.to_sql(
            name = TABLE,
            con=engine,
            if_exists='append',
            index=False,
            method='multi',
            chunksize=50
        )
 
        print(f"Chunk of size {len(chunk)} inserted successfully into {TABLE} table.")
    except Exception as e:
        print(f"Error inserting chunk into Database:{e}")
    finally:
        engine.dispose()
    
def save_to_sql(df : pl.DataFrame):
    """
    Saves a Polars DataFrame to the SQL Server table.
 
    This function converts the Polars DataFrame to a Pandas DataFrame, splits it into chunks, and inserts each chunk into the specified SQL Server table using multithreading for efficiency.
 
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
        chunk_size = 10000
        chunks: List[pd.DataFrame] = [
            df_converted.iloc[i:i + chunk_size]
            for i in range(0,len(df_converted),chunk_size)
        ]
        print(f"Total chunks to insert: {len(chunks)}")
 
        max_workers = min(len(chunks), os.cpu_count() or 4, 8)
        print(f"Using {max_workers} threads for insertion.")
 
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            executor.map(insert_chunk, chunks)
 
        print(f"DataFrame successfully saved to table")
    except Exception as e:
        print(f"Error saving DataFrame: {e}")
    except KeyboardInterrupt as k:
        print("Process interrupted by user.")
        sys.exit(1)

def obtain_db_df() -> pl.DataFrame:
    """
    This function retrieves a DataFrame from the SQL Server database.
    Args:
        None

    Returns:
        pl.DataFrame: A Polars DataFrame containing the data from the SQL Server table.
    """
    start_time = time.time()
    print("Obtaining DataFrame from database...")
    try:
        engine = create_engine(connection_string)
        with engine.connect() as connection:
            query = f"SELECT * FROM {TABLE}"

            df = pl.read_database(query, connection)

        end_time = time.time()
        print(f"DataFrame obtained from database in {end_time - start_time} seconds.")


        if df.is_empty():
            raise ValueError("No data found in the database table.")
        
        return df
    except Exception as e:
        print(f"Error obtaining DataFrame from database: {e}")
        return pl.DataFrame()