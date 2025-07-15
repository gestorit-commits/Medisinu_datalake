import pandas as pd
import polars as pl
from pathlib import Path
import glob
from datetime import date
from dateutil.relativedelta import relativedelta
from polars import DataFrame
from typing import Dict, Iterable, List, Sequence
from src.settings.const import schema_sucre, schema_cerete


DATETIME_FMT = "%Y-%m-%d %H:%M:%S"
DATE_FMT     = "%Y-%m-%d"

def sanitize_cols(df: pl.DataFrame) -> pl.DataFrame:
    """Normaliza encabezados: strip, reemplaza NBSP, cambia espacios por '_'."""
    mapping = {c: c.strip().replace("\xa0", " ").replace(" ", "_") for c in df.columns}
    return df.rename(mapping)

def drop_unnamed(df: pl.DataFrame) -> pl.DataFrame:
    """Quita columnas cuyo nombre comienza por 'unnamed' (insensible a mayúsculas)."""
    keep_cols = [c for c in df.columns if not c.lower().startswith("unnamed")]
    return df.select(keep_cols)

# ───────────────── 1. Lectura universal en Utf8 (pandas → Polars) ──────────────
def read_excel_as_utf8(path: str | Path) -> pl.DataFrame:
    df_pd = pd.read_excel(path, dtype=str, keep_default_na=False, engine="calamine")
    df_pl = pl.from_pandas(df_pd).with_columns(
        [pl.col(c).cast(pl.Utf8, strict=False) for c in df_pd.columns]
    )
    filas, columnas = df_pl.shape
    return df_pl

# ───────────────── 2. Casteo con strict=False selectivo ────────────────────────
def _cast_columns(
    df: pl.DataFrame,
    schema: dict[str, pl.DataType],
    nullable_cols: set[str] | None = None,
) -> pl.DataFrame:
    nullable_cols = nullable_cols or set()

    exprs = []
    for col, dtype in schema.items():
        if col not in df.columns:
            continue

        if dtype == pl.Datetime:
            exprs.append(
                pl.col(col)
                  .str.strptime(pl.Datetime, DATETIME_FMT, strict=False)  
                  .alias(col)
            )
        elif dtype == pl.Date:
            exprs.append(
                pl.col(col)
                  .str.strptime(pl.Date, DATE_FMT, strict=False)
                  .alias(col)
            )

        else:
            exprs.append(
                pl.col(col)
                  .cast(dtype, strict=False if col in nullable_cols else True)
                  .alias(col)
            )

    return df.with_columns(exprs)

def read_file(
    path: str | Path,
    schema: Dict[str, pl.DataType] | None = None,
    etiqueta: str | None = None,
    nullable_cols: Iterable[str] | None = None,
) -> pl.DataFrame:
    df = read_excel_as_utf8(path)
    return df

def read_file_sucre(
    path: str | Path,
    nullable_cols: Iterable[str] | None = None,
) -> pl.DataFrame:
    df = read_file(path, schema_sucre, "Sucre", nullable_cols)
    df_final = _cast_columns(df,schema_sucre)
    return  df_final

def read_file_cerete(
    path: str | Path,
    cast: bool = False,
    nullable_cols: Iterable[str] | None = None,
) -> pl.DataFrame:
    df = read_file(path, schema_sucre, "Sucre", nullable_cols)
    df_final = _cast_columns(df,schema_cerete)
    return df_final

def cargar_archivos(path: Path, regional: str, regimen: str) -> pl.DataFrame:
        """
        Lee un .txt separado por comas (sin encabezado), convierte todo a texto
        y añade columnas REGIONAL y REGIMEN.
        """
        df = (
            pl.read_csv(
                path,
                has_header=False,
                encoding="latin1",
                infer_schema_length=0, 
                separator=",",              
                null_values=[""]           
            )
            .with_columns([
                pl.all().cast(pl.Utf8),
                pl.lit(regional).alias("REGIONAL"),
                pl.lit(regimen).alias("REGIMEN"),
            ])
        )
        return df

def read_ficha_tecnica_cerete(path: Path, *, skiprows: int | None = None, nrows: int | None = None) -> pl.DataFrame:
    pdf = (  
    pd.read_excel(
        path,dtype=str,engine="calamine",skiprows=28,nrows=175)  
    )

    return pl.from_pandas(pdf)


def _build_rango_edad(edades: List[str], tipo: str) -> str:
    """
    • `edades`  : lista como ["12 M", "18 M"]  ó ["5", "7"]  …
    • `tipo`    : "M" si se expresa en meses; de lo contrario se asume en años.
    Devuelve la cadena rango:
        • Un solo valor → "12 M"  ó  "5"
        • Varios valores → "12-18 M"  ó  "5-7"
    """
    # quitar " M", convertir a número y ordenar
    nums = sorted(int(e.replace(" M", "")) for e in edades)

    if len(nums) == 1:
        return f"{nums[0]} M" if tipo == "M" else str(nums[0])
    else:
        rango = f"{nums[0]}-{nums[-1]}"
        return f"{rango} M" if tipo == "M" else rango

def _months_diff(start: date, end: date) -> int:
    """Número de meses naturales (inclusive) entre dos fechas."""
    return (end.year - start.year) * 12 + (end.month - start.month) + 1

def _concat_sorted_unique(valores: Sequence[str]) -> str:
    """Devuelve 'a, b, c' sin duplicados y ordenados alfabéticamente."""
    return ", ".join(sorted(set(valores)))