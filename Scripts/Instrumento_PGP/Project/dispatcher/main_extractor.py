import polars as pl
from polars import DataFrame
from data.extraction import read_file
import glob
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor


# Ajuste de rutas para Cordoba y Sucre correctamente dentro de Project
cordoba_dir = Path(__file__).parent.parent / "Cordoba"
sucre_dir = Path(__file__).parent.parent / "Sucre"
dir_paths = [cordoba_dir, sucre_dir]

def extract_excels() -> DataFrame:
    """
    Extrae todos los archivos Excel de las carpetas Cordoba y Sucre usando multithreading y concatena en un solo DataFrame.
    """

    all_files = []
    for path in dir_paths:
        # Buscar todos los archivos .xlsx en la carpeta
        files = glob.glob(str(path / "*.xlsx"))

        if not files:
            print(f"No Excel files found in {path}")
            continue

        all_files.extend(files)

    if not all_files:
        print("No Excel files found in any directory.")
        return None


    with ThreadPoolExecutor() as executor:
        dfs = list(executor.map(read_file, all_files))
    df = pl.concat(dfs, how="vertical")

    return df

