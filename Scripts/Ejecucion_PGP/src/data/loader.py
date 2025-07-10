import pandas as pd
from typing import Dict, List, Tuple

def load_excel_file(file_path: str, sheets: List[str], 
                   ac_ap_cols: List[int], am_cols: List[int]) -> Dict[str, pd.DataFrame]:
    """
    Load specified sheets from an Excel file into a dictionary of DataFrames.
    Args:
        file_path (str): Path to the Excel file.
        sheets (List[str]): List of sheet names to load.
        ac_ap_cols (List[int]): Column indices for AC and AP sheets.
        am_cols (List[int]): Column indices for AM sheet.
    Returns:
        Dict[str, pd.DataFrame]: Dictionary of DataFrames for each sheet.
    """
    excel_file = pd.ExcelFile(file_path)
    data = {}
    
    for sheet in sheets:
        cols = am_cols if sheet == 'AM' else ac_ap_cols
        data[sheet] = pd.read_excel(excel_file, sheet, usecols=cols)
    
    return data

def standardize_columns(dfs: Dict[str, pd.DataFrame], 
                       am_cols_names: List[str]) -> Dict[str, pd.DataFrame]:
    for sheet, df in dfs.items():
        if sheet == 'AM':
            df.columns = am_cols_names
        elif 'CUPS' in df.columns:
            df = df.rename(columns={'CUPS': 'CUP'})
        dfs[sheet] = df
    return dfs