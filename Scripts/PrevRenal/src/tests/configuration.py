from dotenv import load_dotenv
from sqlalchemy import create_engine
import os

load_dotenv()

USER = os.getenv('USER')
PASSWORD = os.getenv('PASSWORD')
SERVER = os.getenv('SERVER')
DATABASE = os.getenv('DATABASE')
TABLE = os.getenv('TABLE')

def test_engine():
    connection_string = (
    f"mssql+pyodbc://{USER}:{PASSWORD}@{SERVER}/{DATABASE}"
    "?driver=ODBC+Driver+17+for+SQL+Server&trusted_connection=yes&fast_executemany=True"
    )

    engine = create_engine(connection_string)
    assert engine is not None

    return engine


def extract_data(engine):
    with engine.connect() as connection:
        query = f"SELECT * FROM {TABLE}"
        result = connection.execute(query)
        data = result.fetchall()
        return data
