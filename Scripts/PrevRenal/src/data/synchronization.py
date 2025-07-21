import polars as pl
from sqlalchemy import text
from dotenv import load_dotenv
from sqlalchemy import create_engine
import os

load_dotenv()

TABLE = os.getenv('TABLE')

id_col = 'NUMERO_DE_ATENCION'


def delete_rows(rows:pl.DataFrame, engine) -> None:
        """
        Deletes rows from the database based on the provided DataFrame.
        Args:
            rows (pl.DataFrame): DataFrame containing the rows to be deleted.
            engine: SQLAlchemy engine for database connection.
        Returns:
            None
        """
        try:
            with engine.connect() as connection:
 
                for row in rows.iter_rows(named=True):
                    id_value = row[id_col]
                    delete_query = text(f"DELETE FROM {TABLE} WHERE {id_col} = :id_value")
                    connection.execute(delete_query, {"id_value": id_value})
                connection.commit()
            print(f"Deleted {len(rows)} rows from the database")
        except Exception as e:
            print(f"Error deleting rows: {e}")
        finally:
            connection.close()
 
def compare_common_rows(df_excel: pl.DataFrame, df_db: pl.DataFrame, common_ids: set) -> pl.DataFrame:
    """
    Compares common rows between the Excel DataFrame and the database DataFrame.
    Args:
        df_excel (pl.DataFrame): DataFrame from Excel.
        df_db (pl.DataFrame): DataFrame from the database.
        common_ids (set): Common IDs between the two DataFrames.
    Returns:
        pl.DataFrame: Only the rows that have changed.
    """
    if len(common_ids) == 0:
        return pl.DataFrame()
   
   
    df_excel_common = df_excel.filter(pl.col(id_col).is_in(list(common_ids))).sort(id_col)
    df_db_common = df_db.filter(pl.col(id_col).is_in(list(common_ids))).sort(id_col)
   
   
    changed_rows = []
   
   
    for excel_row, db_row in zip(df_excel_common.iter_rows(named=True), df_db_common.iter_rows(named=True)):
       
        has_changes = False
        for col in excel_row.keys():
            if col != id_col and excel_row[col] != db_row[col]:
                has_changes = True
                break
       
        if has_changes:
            changed_rows.append(excel_row)
   
   
    if changed_rows:
        return pl.DataFrame(changed_rows)
    else:
        return pl.DataFrame()

def updates_to_database(changes: dict,connection_string:str) -> None:
    """
    Updates the database with the changes provided in the dictionary.
    Args:
        changes (dict): Dictionary containing 'insert', 'delete', and 'update' DataFrames.
    Returns:
        None
    """

    engine = create_engine(connection_string)
 
    if not changes['insert'].is_empty():
        try:
            changes['insert'].write_database(TABLE, connection_string, if_table_exists='append')
            print(f"Inserted {len(changes['insert'])} rows into the database")
        except Exception as e:
            print(f"Error inserting rows: {e}")
 
    if not changes['delete'].is_empty():
        delete_rows(changes['delete'], engine)
 
    if not changes['update'].is_empty():
        try:
            print(f"Updating {len(changes['update'])} rows that have changes...")
            delete_rows(changes['update'], engine)
            changes['update'].write_database(TABLE, connection_string, if_table_exists='append')
            print(f"Updated {len(changes['update'])} rows in the database")
        except Exception as e:
            print(f"Error updating rows: {e}")
    else:
        print("No rows need updating - all common rows are identical")
 
    return


def sync_database(df_excel: pl.DataFrame, df_database: pl.DataFrame,connection_string:str):
    """
    Synchronizes the database with the provided DataFrames.
    Args:
        df_excel (pl.DataFrame): DataFrame from Excel.
        df_database (pl.DataFrame): DataFrame from the database.
    Returns:
        tuple: (insert_count, delete_count, common_count) or dict with changes
    """
 
    ids_excel = set(df_excel[id_col].to_list())
    ids_database = set(df_database[id_col].to_list())
 
    rows_to_insert = ids_excel - ids_database
    rows_to_delete = ids_database - ids_excel
    common_ids = ids_excel & ids_database
 
    print(f"Rows to insert: {len(rows_to_insert)}"
          f" | Rows to delete: {len(rows_to_delete)}"
          f" | Common rows: {len(common_ids)}")
 
    changes = {
        'insert': pl.DataFrame(),
        'delete': pl.DataFrame(),
        'update': pl.DataFrame()
    }
 
    if len(rows_to_insert) > 0:
        changes['insert'] = df_excel.filter(pl.col(id_col).is_in(list(rows_to_insert)))
        print(f"\n Rows to insert:")
        print(changes['insert'].head())
   
    if len(rows_to_delete) > 0:
        changes['delete'] = df_database.filter(pl.col(id_col).is_in(list(rows_to_delete)))
        print(f"\n Rows to delete:")
        print(changes['delete'].head())
   
    if len(common_ids) > 0:
        changes['update'] = compare_common_rows(df_excel, df_database, common_ids)
        if not changes['update'].is_empty():
            print(f"\n Rows to update:")
            print(changes['update'].head())
        else:
            print(f"\n No updates needed")
 
    updates_to_database(changes)
 
    return len(rows_to_insert), len(rows_to_delete), len(common_ids)