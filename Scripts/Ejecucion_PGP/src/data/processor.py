import pandas as pd
from typing import Dict

def add_event_type(dfs: Dict[str, pd.DataFrame], event_type: str) -> Dict[str, pd.DataFrame]:
    """
    Add an 'EVENTO' column to each DataFrame in the dictionary with the specified event type.
    Args:
        dfs (Dict[str, pd.DataFrame]): Dictionary of DataFrames to modify.
        event_type (str): The event type to assign.
    Returns:
        Dict[str, pd.DataFrame]: The modified dictionary of DataFrames.
    """
    for df in dfs.values():
        df['EVENTO'] = event_type
    return dfs

def map_months_and_year(df: pd.DataFrame) -> pd.DataFrame:
    df['ANIO'] = df['FECHA'].dt.year
    df['MES'] = df['FECHA'].dt.month_name(locale='es_ES').str.upper()
    return df[['MES', 'CUP', 'ANIO', 'ID', 'EVENTO']]