import polars as pl
import pandas as pd
from src.utils.sql_save import connection_string
 
id_columns = ['MES','CUP','ANIO','EVENTO']
 
def compare_common_rows(df_excel:pd.DataFrame, df_db:pd.DataFrame, common_ids:set) -> pd.DataFrame :
    """
    Compares the common rows between two DataFrames based on specified ID columns.
    Returns a DataFrame with the differences.
    Args:
        df_excel (pd.DataFrame): DataFrame from Excel.
        df_db (pd.DataFrame): DataFrame from the database.
        common_ids (set): Set of tuples representing common IDs.
    Returns:
        pd.DataFrame: DataFrame containing the differences between common rows.
    """
   
    if len(common_ids) == 0:
        return pd.DataFrame()  
   
   
    df_excel_common = df_excel[
        df_excel[id_columns].apply(tuple, axis=1).isin(common_ids)
    ].copy()
   
    df_db_common = df_db[
        df_db[id_columns].apply(tuple, axis=1).isin(common_ids)
    ].copy()
   
   
    df_excel_common = df_excel_common.sort_values(id_columns).reset_index(drop=True)
    df_db_common = df_db_common.sort_values(id_columns).reset_index(drop=True)
   
   
    if len(df_excel_common) == len(df_db_common):
        differences = df_excel_common.compare(df_db_common)
        return differences
    else:
        print("Error: The number of common rows does not match between the two DataFrames.")
        return pd.DataFrame()
   
def apply_changes_to_db(changes: dict, connection) -> None:
    """
    Applies the changes to the database.
    Args:
        changes (dict): Dictionary containing changes to be applied.
        connection: Database connection object.
    Returns:
        None
    """
   
    if 'delete' in changes:
        print(changes['delete'])
   
     
    if 'update' in changes:
        print(changes['update'])
   
   
    if 'insert' in changes:
        print(changes['insert'])
 
def synchronize_data(df_excel:pd.DataFrame, df_db:pd.DataFrame) -> dict:
    """
    Synchronizes data between an Excel DataFrame and a database DataFrame.
    Args:
        df_excel (pd.DataFrame): DataFrame from Excel.
        df_db (pd.DataFrame): DataFrame from the database.  
    Returns:
        dict: Dictionary containing changes to be applied."""
 
    df_excel['CUP'] = df_excel['CUP'].fillna(0).astype('str')
    df_db['CUP'] = df_db['CUP'].fillna(0).astype('str')
   
    
 
    ids_excel = set(df_excel[id_columns].itertuples(index=False, name=None))
    ids_db = set(df_db[id_columns].itertuples(index=False, name=None))
   
    to_insert = ids_excel - ids_db
    to_delete = ids_db - ids_excel
    common_ids = ids_excel & ids_db
   
   
    print(f"  Changes needed:")
    print(f"  - Rows to insert: {len(to_insert)}")
    print(f"  - Rows to delete: {len(to_delete)}")
    print(f"  - Common Rows: {len(common_ids)}")
 
 
    changes = {
        'insert': pd.DataFrame(),
        'delete': pd.DataFrame(),
        'update': pd.DataFrame()
    }
   
    if len(to_insert) > 0:
        changes['insert'] = df_excel[
            df_excel[id_columns].apply(tuple, axis=1).isin(to_insert)
        ]
        print(f"\n Rows to insert:")
        print(changes['insert'].head())
   
    if len(to_delete) > 0:
        changes['delete'] = df_db[
            df_db[id_columns].apply(tuple, axis=1).isin(to_delete)
        ]
        print(f"\n Rows to delete:")
        print(changes['delete'].head())
   
    if len(common_ids) > 0:
        changes['update'] = compare_common_rows(df_excel, df_db, common_ids)
        if not changes['update'].empty:
            print(f"\n Rows to update:")
            print(changes['update'].head())
        else:
            print(f"\n No updates needed")

    apply_changes_to_db(changes, connection_string)
 
    return changes
 