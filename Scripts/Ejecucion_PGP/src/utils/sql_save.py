import pandas as pd
from pandas import DataFrame
from dotenv import load_dotenv
from sqlalchemy import create_engine
import pyodbc
import os
 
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
 
def save_to_sql(df:DataFrame) -> None:
 
    try:
        engine = create_engine(connection_string)
        with engine.connect() as connection:
            df.to_sql(TABLE,con=connection,if_exists='append', index=False)
 
        print("DataFrame guardado exitosamente en SQL.")
 
 
        show_sql_tables()
 
    except Exception as e:
        print(f"Error al guardar el DataFrame en SQL: {e}")
 
 
def show_sql_tables() -> None:
    try:
        engine = create_engine(connection_string)
        with engine.connect() as connection:
            df= pd.read_sql(f"SELECT * FROM {TABLE}", con=connection)
 
        if df.empty:
            raise ValueError("No hay datos en la tabla.")
       
        return df
 
    except Exception as e:
        print(f"Error al mostrar las tablas de SQL: {e}")
 