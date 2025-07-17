from pathlib import Path
from typing import Sequence, List
import polars as pl
from polars import DataFrame
from src.data.extractor import read_file,read_file_cerete, read_file_sucre,cargar_archivos,read_ficha_tecnica_cerete
from src.settings.const import files_base_inicial_pym
from src.data.transformation import build_personas

BASE = Path(__file__).parent.parent.parent.parent
OUT = BASE / "Salidas Por parte"
Path_sucre = BASE / "NOTAS_TECNICAS" / files_base_inicial_pym[0]
Path_cerete = BASE / "NOTAS_TECNICAS" / files_base_inicial_pym[1]
Path_telefonos = BASE / "NOTAS_TECNICAS" / files_base_inicial_pym[2]
dir_paths_csv =[(BASE / "BDUA_PYM/CERETE/MAYO_2025/EPS0482133607052025_C.txt",   "CERETE", "CONTRIBUTIVO"),
            (BASE / "BDUA_PYM/CERETE/MAYO_2025/ESS2072133607052025_S.txt",   "CERETE", "SUBSIDIADO"),
            (BASE / "BDUA_PYM/SUCRE/MAYO_2025/EPS0482204207052025_C.txt",  "SUCRE",  "CONTRIBUTIVO"),
            (BASE / "BDUA_PYM/SUCRE/MAYO_2025/ESS2072204207052025_S.txt",  "SUCRE",  "SUBSIDIADO")]

Path_ficha_tecnica_sucre = BASE / "NOTAS_TECNICAS" / "Anexo N°19 Nota técnica PYM_SUCRE COPIA.xlsx"
Path_ficha_tecnica_cerete = BASE / "NOTAS_TECNICAS" / "Anexo 19 Nota tecnica.xlsx"

def dispacher ():
    df_sucre  = read_file_sucre(Path_sucre)
    df_cerete = read_file_cerete(Path_cerete)
    df_telefonos = read_file(Path_telefonos)
    personas = build_personas(df_cerete,df_telefonos,df_sucre)
    return personas

def extract_txt() -> DataFrame:

    dfs = []
    for fp, reg, regim in dir_paths_csv:
        dfs.append(cargar_archivos(fp, reg, regim))

    lista_bases = dfs
    personas_actualizadas = pl.concat(lista_bases) 

    return personas_actualizadas  

ficha_tecnica_sucre = read_file(Path_ficha_tecnica_sucre)
ficha_tecnica_cerete = read_ficha_tecnica_cerete(Path_ficha_tecnica_cerete)  

def actualizar_actividades(
    base_datos: pl.DataFrame,
    reglas: pl.DataFrame,
    on: Sequence[str] = ("REGIONAL", "EDAD", "NOMBRE_TECNOLOGIA"),
) -> pl.DataFrame:
    """
    Devuelve las actividades de `base_datos` que tienen match exacto en `reglas`
    según las columnas indicadas en `on` (inner-join).
    """
    return base_datos.join(reglas, on=on, how="inner")

reglas_primera_infancia = pl.read_parquet(BASE /"REGLAS"/ "reglas_primera_infancia.parquet")
reglas_infancia         = pl.read_parquet(BASE /"REGLAS"/ "reglas_infancia.parquet")
reglas_adolescencia     = pl.read_parquet(BASE /"REGLAS"/ "reglas_adolescencia.parquet")
reglas_juventud         = pl.read_parquet(BASE /"REGLAS"/ "reglas_juventud.parquet")
reglas_adultez          = pl.read_parquet(BASE /"REGLAS"/ "reglas_adultez.parquet")
reglas_vejez            = pl.read_parquet(BASE /"REGLAS"/ "reglas_vejez.parquet")

