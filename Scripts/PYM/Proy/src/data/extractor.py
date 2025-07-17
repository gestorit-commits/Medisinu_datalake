import pandas as pd
import polars as pl
from pathlib import Path
import glob
from datetime import date, datetime
from dateutil.relativedelta import relativedelta
from polars import DataFrame
from typing import Dict, Iterable, List, Sequence, Optional
from src.settings.const import schema_sucre, schema_cerete
from datetime import datetime
from dateutil import parser as dt_parser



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

def read_plantillas_citas(path_xlsx: Path) -> pl.DataFrame:
    """
    - Salta las primeras 5 filas (skiprows=5)
    - Elimina las columnas 3,4,6,7,8,9,10 y 12 (posiciones 1‑based en R →
      0‑based en pandas son 2,3,5,6,7,8,9,11)
    - Añade columna 'Mes' con el nombre del archivo (sin extensión)
    """
    pdf = pd.read_excel(path_xlsx, skiprows=5, engine="calamine")
    cols_to_drop = [0,3,4,6,7, 8, 9, 10, 12]              
    pdf = pdf.drop(pdf.columns[cols_to_drop], axis=1)
    df = pl.from_pandas(pdf)
    df = df.with_columns(pl.all().cast(pl.Utf8))
    df = df.with_columns(pl.lit(path_xlsx.stem).alias("Mes"))
    return df

def _parse_fecha(s: str | None):
    if not s or str(s).strip() == "":
        return None
    for fmt in ("%d/%m/%Y %I:%M %p", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    # fallback al parser libre
    try:
        return dt_parser.parse(s, dayfirst=True).date()
    except Exception:
        return None
    
def _parse_ddmmyyyy(d: str | None):
    if d is None or str(d).strip() == "":
        return None
    try:
        return datetime.strptime(d, "%d/%m/%Y").date()
    except ValueError:
        try:
            return dt_parser.parse(d, dayfirst=True).date()
        except Exception:
            return None    
        
#BASE MEDICAMENTOS

def _leer_xlsx(path: Path) -> pl.DataFrame:
    """
    Lee un xlsx con pandas y devuelve un DataFrame Polars
    conservando los encabezados originales.
    """
    pdf = pd.read_excel(path)           # sin skiprows
    df  = pl.from_pandas(pdf)
    df = df.with_columns(pl.all().cast(pl.Utf8))
    return df


def _leer_archivos_medicamentos(carpeta: Path, regional: str) -> pl.DataFrame:
    """
    Recorre todos los .xlsx de 'carpeta', los une y añade columnas:
      - MES      : nombre del archivo (sin extensión) en mayúsculas
      - REGIONAL : parámetro recibido
    """
    archivos = sorted(carpeta.glob("*.xlsx"))
    if not archivos:
        print(f"[WARN] Carpeta {carpeta} sin archivos .xlsx")
        return pl.DataFrame()

    dfs = []
    for archivo in archivos:
        df = _leer_xlsx(archivo).with_columns(
            pl.lit(archivo.stem.upper()).alias("MES"),
            pl.lit(regional).alias("REGIONAL")
        )
        dfs.append(df)

    return pl.concat(dfs, how="vertical", rechunk=True)


def _parse_fecha_medicamento(fecha_str: Optional[str]) -> Optional[datetime.date]:  # type: ignore
    """Parsea 'dd/mm/YYYY HH:MM:SS' ➜ date; acepta None/celdas vacías."""
    if fecha_str is None or str(fecha_str).strip() == "":
        return None
    try:
        return datetime.strptime(str(fecha_str), "%d/%m/%Y %H:%M:%S").date()
    except ValueError:
        try:
            # algunos archivos vienen solo 'dd/mm/YYYY'
            return datetime.strptime(str(fecha_str), "%d/%m/%Y").date()
        except ValueError:
            return None


def _coerce_to_date(expr: pl.Expr, fmt: str = "%Y-%m-%d") -> pl.Expr:
    """
    Devuelve una expresión Date:
      • Si la columna YA es Date → se mantiene.
      • Si es string → intenta cast y luego strptime si quedó null.
      • Si es datetime → lo baja a Date.
    """
    return (
        # 1) este cast no rompe nada: Date→Date, Datetime→Date, Str→null
        expr.cast(pl.Date, strict=False)
        # 2) lo que siga en null (strings) lo parseamos con el formato dado
        .fill_null(
            expr.str.strptime(pl.Date, fmt, strict=False)
        )
    )      

def armonizar_tipos(dfs, forzar_a_int64=("REALIZADAS",)):
    """Convierte las columnas listadas a Int64 en todos los data‑frames."""
    resultado = []
    for df in dfs:
        exprs = [
            pl.col(col).cast(pl.Int64, strict=False)   # strict=False → null si no puede
            for col in forzar_a_int64
            if col in df.columns and df[col].dtype != pl.Int64
        ]
        resultado.append(df.with_columns(exprs) if exprs else df)
    return resultado