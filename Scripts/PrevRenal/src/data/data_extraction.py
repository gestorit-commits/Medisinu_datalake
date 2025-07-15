from polars import DataFrame, read_excel

def read_file(path:str) -> DataFrame:

    df = read_excel(
        path,
        engine='calamine'
    )

    return df