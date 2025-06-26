"""
ETL consolidado PGP → Python + DuckDB


Instala dependencias:
    pip install pandas duckdb pyarrow openpyxl
"""

from pathlib import Path
from typing import Sequence
import pandas as pd
import duckdb
import string

# ───────────────────────────────
# 1 · Utilidades
# ───────────────────────────────

MONTH_MAP = {f"{i:02}": m for i, m in enumerate(
    ["ENERO","FEBRERO","MARZO","ABRIL","MAYO","JUNIO","JULIO","AGOSTO","SEPTIEMBRE","OCTUBRE","NOVIEMBRE","DICIEMBRE"],1)}

month_name_es = lambda s: s.dt.strftime("%m").map(MONTH_MAP)


def first_existing(cols: Sequence[str], df: pd.DataFrame) -> str | None:
    return next((c for c in cols if c in df.columns), None)


def find_col(df: pd.DataFrame, keywords: Sequence[str]) -> str | None:
    for kw in keywords:
        for c in df.columns:
            if kw.lower() in c.lower():
                return c
    return None


def pick_col(df: pd.DataFrame, candidates: Sequence[str], keywords: Sequence[str]) -> str:
    col = first_existing(candidates, df) or find_col(df, keywords)
    if col is None:
        raise KeyError(f"No se encontró columna con candidates {candidates} ni keywords {keywords}")
    return col

# ───────────────────────────────
# 2 · Lectura flexible de una hoja
# ───────────────────────────────

def _assign_letters(df: pd.DataFrame) -> pd.DataFrame:
    letters = list(string.ascii_uppercase)
    if df.shape[1] > len(letters):
        letters.extend(f"AA{i}" for i in range(df.shape[1]-len(letters)))
    df.columns = letters[: df.shape[1]]
    return df


def read_sheet_common(df: pd.DataFrame, no_header: bool = False) -> pd.DataFrame:
    """Convierte DataFrame crudo en formato estandarizado."""
    # Heurísticas adicionales para hojas sin encabezado
    if no_header:
        df = _assign_letters(df)

    cup_col = pick_col(
        df,
        ["CUP", "CUPS", "COD_CUP", "CUP...7", "G...6", "G", "F"],
        ["CUP"],
    )
    id_col = pick_col(
        df,
        ["ID", "ID...4", "DOCUMENTO", "DOC", "CEDULA", "D", "E"],
        ["ID", "DOC"],
    )
    fecha_col = pick_col(
        df,
        ["FECHA", "E", "FEC", "C", "O"],
        ["FECH"],
    )

    df = (
        df.assign(Fecha=pd.to_datetime(df[fecha_col], errors="coerce"))
          .loc[lambda d: d["Fecha"].notna(), ["Fecha", cup_col, id_col]]
          .rename(columns={cup_col: "CUPS", id_col: "DOCUMENTO"})
    )
    df["MES"] = month_name_es(df["Fecha"])
    df["AÑO"] = df["Fecha"].dt.year.astype(str)
    return df[["MES", "CUPS", "AÑO", "DOCUMENTO"]]


def load_sheet(path: Path, sheet: str, allow_no_header: bool = False) -> pd.DataFrame:
    try:
        df_raw = pd.read_excel(path, sheet_name=sheet)
        return read_sheet_common(df_raw)
    except Exception as e:
        if not allow_no_header:
            raise
        print(f"⚠  {path.name} -> '{sheet}': {e}.  Reintentando sin encabezados …")
        df_raw = pd.read_excel(path, sheet_name=sheet, header=None)
        return read_sheet_common(df_raw, no_header=True)

# ───────────────────────────────
# 3 · Agregación por evento
# ───────────────────────────────

def aggregate_event(parts: list[pd.DataFrame], evento: str) -> pd.DataFrame:
    df = pd.concat(parts, ignore_index=True, copy=False)
    df = df[df["CUPS"].notna()]
    out = df.groupby(["MES", "CUPS", "AÑO"], as_index=False).size().rename(columns={"size":"total"})
    out["Evento"] = evento
    return out

# ───────────────────────────────
# 4 · Flujo principal
# ───────────────────────────────

def main():
    BASE = Path(r"C:\Users\DautmerJavierContrer\OneDrive - Inovait SAS\Medisinu\Script R - Python - Gomedisys\PGP\PGP")

    config = [
        ("PGP MTR.xlsx",                 "MONT_PGP"),
        ("PGP LRC - CRT.xlsx",          "LOR_CRT_PGP"),
        ("PGP SINCELEJO CONTRIBUTIVO.xlsx", "SINC_CONT_PGP"),
        ("PGP SINCELEJO SUBSIDIADO.xlsx",    "SINC_SUB_PGP"),
    ]

    all_events = []
    for fname, evento in config:
        p = BASE / fname
        print(f"• Procesando {fname} …")
        frames = [
            load_sheet(p, "AC", allow_no_header=True),
            load_sheet(p, "AM", allow_no_header=True),
            load_sheet(p, "AP", allow_no_header=True),
        ]
        all_events.append(aggregate_event(frames, evento))

    consolidado = pd.concat(all_events, ignore_index=True)

    out = BASE / "consolidado_ejecucion_python.parquet"
    with duckdb.connect() as con:
        con.register("tbl", consolidado)
        con.execute(f"COPY tbl TO '{out}' (FORMAT PARQUET);")

    print("\n✔  Parquet generado:", out)

if __name__ == "__main__":
    main()
