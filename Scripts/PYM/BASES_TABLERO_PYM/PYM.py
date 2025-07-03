# ─────────────────────────── 0 · IMPORTS Y RUTAS ────────────────────────────
from pathlib import Path
import pandas as pd          
import polars as pl          
import time
from contextlib import contextmanager
from datetime import date, timedelta
from dateutil.relativedelta import relativedelta
import numpy as np
import re

HOY = date.today()  

@contextmanager
def timer(msg: str):
    start = time.perf_counter()
    yield
    elapsed = time.perf_counter() - start
    print(f"⏱️  {msg:<35} {elapsed:8.2f} s")


# ── Config · imprime hasta 100 columnas sin colapsar ────────────────────────
if hasattr(pl.Config, "set_tbl_columns"):   # versiones ≤ 0.19.x
    pl.Config.set_tbl_columns(100)
else:                                       # versiones ≥ 0.20.x
    pl.Config.set_tbl_cols(100)


BASE = Path(r"C:/Users/DautmerJavierContrer/OneDrive - Inovait SAS/Medisinu/Script R - Python - Gomedisys/PYM")
NT   = BASE / "NOTAS_TECNICAS"
OUT  = BASE / "Salidas Por parte"
REGLAS  = BASE / "REGLAS"
OUT.mkdir(exist_ok=True, parents=True)
REGLAS.mkdir(exist_ok=True, parents=True)

# ─────────────────────────── 1 · HELPERS ────────────────────────────────────
def read_excel_to_pl(path: Path) -> pl.DataFrame:
    """Lee un .xlsx en pandas y lo convierte a Polars (todo como texto)."""
    return pl.from_pandas(pd.read_excel(path, dtype=str, engine="calamine"))

def sanitize_cols(df: pl.DataFrame) -> pl.DataFrame:
    """Normaliza encabezados: strip, reemplaza NBSP, cambia espacios por '_'."""
    mapping = {c: c.strip().replace("\xa0", " ").replace(" ", "_") for c in df.columns}
    return df.rename(mapping)

def read_excel_to_pl_adv(path: Path, *, skiprows: int | None = None, nrows: int | None = None) -> pl.DataFrame:
    pdf = pd.read_excel(
        path,
        dtype=str,
        engine="calamine",
        skiprows=skiprows,
        nrows=nrows
    )
    return pl.from_pandas(pdf)

def select_safe(df: pl.DataFrame, mapping: dict[str, str], extra_cols: dict[str, str] | None = None) -> pl.DataFrame:
    """
    mapping:  columna_origen -> columna_destino
    extra_cols: dict nombre_destino -> valor_literal (se añaden con with_columns)
    Devuelve df con columnas seleccionadas y renombradas (sólo las que existan).
    """
    exprs = [pl.col(o).alias(n) for o, n in mapping.items() if o in df.columns]
    df2 = df.select(exprs)
    if extra_cols:
        df2 = df2.with_columns([pl.lit(v).alias(k) for k, v in extra_cols.items()])
    return df2

def drop_unnamed(df: pl.DataFrame) -> pl.DataFrame:
    """Quita columnas cuyo nombre comienza por 'unnamed' (insensible a mayúsculas)."""
    keep_cols = [c for c in df.columns if not c.lower().startswith("unnamed")]
    return df.select(keep_cols)    

def age_metrics(birth):
    if birth is None or pd.isna(birth):
        return None

    # ── Asegura que ambas sean datetime.date ─────────────────────
    if isinstance(birth, pd.Timestamp):
        birth = birth.date()
    elif not isinstance(birth, date):
        # por si viniera como string
        birth = pd.to_datetime(birth).date()

    rd = relativedelta(HOY, birth)
    edad_a = rd.years
    edad_m_tot = edad_a * 12 + rd.months
    edad_d_tot = (HOY - birth).days
    edad_m = rd.months
    edad_d = rd.days

    edad_amd  = (
        f"0 años, {edad_m_tot} meses, {edad_d} días"
        if edad_a < 1
        else f"{edad_a} años, {edad_m} meses, {edad_d} días"
    )
    edad_repr = f"{edad_m_tot} M" if edad_a < 3 else str(edad_a)

    if   edad_a <= 5:  curso = "PRIMERA_INFANCIA"
    elif edad_a <=11:  curso = "INFANCIA"
    elif edad_a <=17:  curso = "ADOLESCENCIA"
    elif edad_a <=28:  curso = "JUVENTUD"
    elif edad_a <=59:  curso = "ADULTEZ"
    else:              curso = "VEJEZ"

    return dict(
        EDAD_AÑOS          = edad_a,
        EDAD_MESES_TOTALES = edad_m_tot,
        EDAD_DIAS_TOTALES  = edad_d_tot,
        EDAD_MESES         = edad_m,
        EDAD_DIAS          = edad_d,
        EDAD_AMD           = edad_amd,
        EDAD               = edad_repr,
        CURSO_VIDA         = curso,
    )

def rep(values, times):
    """
    Imitación rápida de R::rep() para listas planas.
      • values  → un valor único o una lista de valores.
      • times   → entero o lista de enteros con la misma longitud que values.
    Devuelve una lista expandida.
    """
    if not isinstance(values, list):
        values = [values]

    if isinstance(times, list):
        return [v for v, n in zip(values, times) for _ in range(n)]
    else:
        return values * times

def actualizar_actividades(base: pl.DataFrame, reglas: pl.DataFrame) -> pl.DataFrame:
    return base.join(
        reglas,
        on=["REGIONAL", "EDAD", "NOMBRE_TECNOLOGIA"],
        how="inner"
    )

def edades_durante_contrato(fecha_nac, fecha_ini, fecha_fin):
    # ── normalizar a Timestamp ────────────────────────────────────────────
    fecha_nac = pd.to_datetime(fecha_nac)
    fecha_ini = pd.to_datetime(fecha_ini)
    fecha_fin = pd.to_datetime(fecha_fin)

    fechas = pd.date_range(fecha_ini, fecha_fin, freq="MS")   # cada mes inicio
    edad_meses = (fechas.year - fecha_nac.year) * 12 + (fechas.month - fecha_nac.month)

    edad_fmt = [
        f"{m} M" if m < 36 else str(m // 12)
        for m in edad_meses
    ]
    return pd.DataFrame({"FECHA": fechas, "EDAD": edad_fmt}) 

def merge_list_strings(series: pl.Series) -> str:
        """Une todas las cadenas 'a, b' → lista única ordenada → str."""
        vals = set()
        for s in series:
            vals.update(map(str.strip, s.split(",")))
        return ", ".join(sorted(vals))

def num_actividades(row):
        edades_obj   = row["EDAD_QUE_TUVO"]
        freq         = row["frecuencia_meses"]
        tech         = row["NOMBRE_TECNOLOGIA"]
        doc          = row["DOCUMENTO"]

        # 0. valores por defecto
        motivo = pd.NA
        valor_freq = 1 if freq == 12 else 2 if freq == 6 else 1

        # 1. NA en datos básicos
        if pd.isna(edades_obj) or pd.isna(freq) or pd.isna(tech):
            motivo = f"Datos faltantes para DOC {doc}"
            return valor_freq if pd.notna(freq) else 0, motivo

        # 2. separa edades
        edades = [e.strip() for e in str(edades_obj).split(",") if e.strip()]
        if not edades:
            motivo = f"EDAD_QUE_TUVO vacía para DOC {doc}"
            return valor_freq, motivo

        meses = [int(e[:-2]) for e in edades if e.endswith("M")]
        años  = [int(e)      for e in edades if e.isnumeric()]
        meses += [a * 12 for a in años]

        if not meses:
            motivo = f"Edades no numéricas para DOC {doc}"
            return valor_freq, motivo

        rangos = rangos_actividades.get(tech)
        if rangos is None:
            motivo = f"Actividad sin rangos predefinidos para DOC {doc}"
            return valor_freq, motivo

        rangos_ok = sum(any(r0 <= m <= r1 for m in meses) for r0, r1 in rangos)
        if rangos_ok == 0:
            motivo = f"Ninguna edad coincide con rangos para DOC {doc}"
            rangos_ok = 1

        return rangos_ok * valor_freq, motivo 

def num_actividades(row):
    edades_obj   = row["EDAD_QUE_TUVO"]
    freq         = row["frecuencia_meses"]
    tech         = row["NOMBRE_TECNOLOGIA"]
    doc          = row["DOCUMENTO"]

    # 0. valores por defecto
    motivo = pd.NA
    valor_freq = 1 if freq == 12 else 2 if freq == 6 else 1

    # 1. NA en datos básicos
    if pd.isna(edades_obj) or pd.isna(freq) or pd.isna(tech):
        motivo = f"Datos faltantes para DOC {doc}"
        return valor_freq if pd.notna(freq) else 0, motivo

    # 2. separa edades
    edades = [e.strip() for e in str(edades_obj).split(",") if e.strip()]
    if not edades:
        motivo = f"EDAD_QUE_TUVO vacía para DOC {doc}"
        return valor_freq, motivo

    meses = [int(e[:-2]) for e in edades if e.endswith("M")]
    años  = [int(e)      for e in edades if e.isnumeric()]
    meses += [a * 12 for a in años]

    if not meses:
        motivo = f"Edades no numéricas para DOC {doc}"
        return valor_freq, motivo

    rangos = rangos_actividades.get(tech)
    if rangos is None:
        motivo = f"Actividad sin rangos predefinidos para DOC {doc}"
        return valor_freq, motivo

    rangos_ok = sum(any(r0 <= m <= r1 for m in meses) for r0, r1 in rangos)
    if rangos_ok == 0:
        motivo = f"Ninguna edad coincide con rangos para DOC {doc}"
        rangos_ok = 1

    return rangos_ok * valor_freq, motivo

def edades_a_meses(cadena):
    """Devuelve lista de edades en meses a partir de '1 M, 2, 3 M'."""
    edades = [e.strip() for e in re.split(r",\s*", cadena) if e.strip()]
    meses = []
    for e in edades:
        if e.endswith("M"):
            meses.append(int(e[:-1].strip()))
        elif e.isdigit():
            meses.append(int(e) * 12)
    return meses

def prox_umbral(m):
    """36→48, 48→60, 60→72, otro→m+1"""
    return {36:48, 48:60, 60:72}.get(m, m+1)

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
                infer_schema_length=0,      # no hace segunda pasada para tipar
                separator=",",              # explícito por claridad
                null_values=[""]            # trata cadena vacía como NULL
            )
            .with_columns([
                pl.all().cast(pl.Utf8),
                pl.lit(regional).alias("REGIONAL"),
                pl.lit(regimen).alias("REGIMEN"),
            ])
        )
        return df    

def fecha_tope_py(row):
    # datos básicos
    nac         = row.FECHA_NACIMIENTO
    edad_que    = row.EDAD_QUE_TUVO
    freq        = row.frecuencia_meses
    tech        = row.NOMBRE_TECNOLOGIA
    contrato    = contratos[row.REGIONAL]
    ini_cto, fin_cto = contratos[row.REGIONAL]["inicio"], contratos[row.REGIONAL]["fin"]
    ini_cto = pd.Timestamp(ini_cto)
    fin_cto = pd.Timestamp(fin_cto)

    # valores por defecto
    if pd.isna(edad_que) or pd.isna(freq) or pd.isna(tech) or pd.isna(nac):
        return pd.Series([pd.NaT, "datos faltantes", np.nan])

    meses = edades_a_meses(edad_que)
    if not meses:
        return pd.Series([pd.NaT, "EDAD_QUE_TUVO vacío", np.nan])

    rangos = rangos_actividades.get(tech)
    procesar_meses = bool(rangos) and (any(m < 36 for m in meses) or max(meses)<5*12)

    fechas = []
    if procesar_meses and rangos:
        # rangos definidos
        for (lo,hi) in rangos:
            in_rango = [m for m in meses if lo<=m<=hi]
            if in_rango:
                m_max = max(in_rango)
                m_obj = prox_umbral(m_max)
                f_obj = nac + relativedelta(months=m_obj) - timedelta(days=1)
                if ini_cto <= f_obj <= fin_cto:
                    fechas.append(f_obj)
        if not fechas:   # fallback
            m_obj = prox_umbral(max(meses))
            f_obj = nac + relativedelta(months=m_obj) - timedelta(days=1)
            fechas.append(min(fin_cto, max(ini_cto, f_obj)))
    else:
        # sin rangos o se procesa en años
        if procesar_meses:
            m_obj = prox_umbral(max(meses))
            f_obj = nac + relativedelta(months=m_obj) - timedelta(days=1)
        else:
            a_obj = max(m//12 for m in meses)
            f_obj = nac + relativedelta(years=a_obj+1) - timedelta(days=1)
        fechas.append(min(fin_cto, max(ini_cto, f_obj)))

    # limitar cantidad por num_actividades
    n_act = int(row.NUM_ACTIVIDADES or 1)
    fechas = fechas[:n_act]
    if not fechas:
        return pd.Series([pd.NaT, "no fechas dentro del contrato", np.nan])

    # para compatibilidad con R devolvemos solo la primera (actividad_num=1)
    return pd.Series([fechas[0], pd.NA, 1])


def fecha_atencion_py(row):
    if pd.isna(row.fecha_tope):
        return pd.NaT

    freq = int(row.frecuencia_meses)
    f_base = row.fecha_tope - relativedelta(months=freq) + timedelta(days=1)

    # ── normaliza extremos de contrato a Timestamp ───────────────
    cto = contratos[row.REGIONAL]
    ini = pd.Timestamp(cto["inicio"])
    fin = pd.Timestamp(cto["fin"])

    # acotar al contrato
    f_base = max(ini, min(f_base, fin))

    return f_base        

with timer("Completo:"):
    # ─────────────────────────── 2 · CARGA DE ARCHIVOS ─────────────────────────
    with timer("Leer Sucre"):
        sucre  = sanitize_cols(read_excel_to_pl(NT / "Anexo Nº1 Base de datos de afiliados capitados.xlsx"))
    with timer("Leer Cerete"):
        cerete = sanitize_cols(read_excel_to_pl(NT / "Anexo Nº1 Base de datos de afiliados Georreferenciada.xlsx"))
    with timer("Leer Telefonos"):
        telefonos = sanitize_cols(read_excel_to_pl(NT / "Datos_Pacientes_cerete.xlsx"))

    # ───────────────── 3 · ENRIQUECER CERETÉ CON TELÉFONOS ─────────────────────
    with timer("Enriquecer Cerete"):
        cerete = (
            cerete.rename({"bdic_afiliado": "DOCUMENTO"})  # llave para el join
                .with_columns(pl.col("DOCUMENTO").cast(pl.Utf8))
                .join(
                    telefonos.select("DOCUMENTO", "TELEFONO_MOVIL", "TELEFONO1", "TELEFONO2"),
                    on="DOCUMENTO",
                    how="left"
                )
                .with_columns(
                    pl.coalesce(
                        [pl.col("TELEFONO_MOVIL"), pl.col("TELEFONO1"), pl.col("TELEFONO2")]
                    ).alias("CELULAR")
                )
                .drop(["TELEFONO_MOVIL", "TELEFONO1", "TELEFONO2"])
        )

    # ───────────────── 4 · MAPEOS DE COLUMNAS ───────────────────────────────────
    with timer("Mapear Cerete"):
        map_cerete = {
            "bdic_tipo_doc_afiliado": "TIPO_DOCUMENTO",
            "DOCUMENTO":              "DOCUMENTO",
            "bdic_primer_apellido":   "PRIMER_APELLIDO",
            "bdic_segundo_apellido":  "SEGUNDO_APELLIDO",
            "bdic_primer_nombre":     "PRIMER_NOMBRE",
            "bdic_segundo_nombre":    "SEGUNDO_NOMBRE",
            "bdif_nacimiento":        "FECHA_NACIMIENTO",
            "EDAD":                   "EDAD",
            "POBLACION":              "EDAD_AMD",
            "CURSO_VIDA":             "CURSO_VIDA",
            "bdic_sexo":              "SEXO",
            "bdic_zona":              "ZONA",
            "bdic_direccion":         "DIRECCION",
            "CELULAR":                "CELULAR",
            "bdic_regimen":           "REGIMEN",
        }
    with timer("Mapear Sucre"):
        map_sucre = {
        
        "ACPC_TIPO_DOC_AFILIADO": "TIPO_DOCUMENTO",
        "ACPC_AFILIADO":          "DOCUMENTO",
        "AFIC_PRIMER_APELLIDO":   "PRIMER_APELLIDO",
        "AFIC_SEGUNDO_APELLIDO":  "SEGUNDO_APELLIDO",
        "AFIC_PRIMER_NOMBRE":     "PRIMER_NOMBRE",
        "AFIC_SEGUNDO_NOMBRE":    "SEGUNDO_NOMBRE",
        "AFIF_NACIMIENTO":        "FECHA_NACIMIENTO",
        "EDAD":                   "EDAD",
        "POBLACION":              "EDAD_AMD",
        "CURSO_VIDA":             "CURSO_VIDA",
        "AFIC_SEXO":              "SEXO",
        "AFIC_ZONA":              "ZONA",
        "AFIC_DIRECCION":         "DIRECCION",
        "AFIC_CELULAR":           "CELULAR",
        "AFIC_REGIMEN":           "REGIMEN",
        "REGIONAL":               "REGIONAL",
        "AFIC_CORREO":            "CORREO",
        "AFIC_TELEFONO":          "TELEFONO",
    }

    # ───────────────── 5 · SELECT + RENAME ROBUSTO ──────────────────────────────
    with timer("Seleccionar Cerete"):
        cerete_sel = select_safe(cerete, map_cerete, extra_cols={"REGIONAL": "CERETE","CORREO":"","TELEFONO":""})
    with timer("Seleccionar Sucre"):
        sucre_sel  = select_safe(sucre,  map_sucre)  # ya trae REGIONAL nativo

    # ───────────────── 6 · AJUSTES DE TIPOS ─────────────────────────────────────
    """
    with timer("Ajustar tipos"):
        to_float = lambda s: pl.col(s).cast(pl.Float64, strict=False)
        cerete_sel = cerete_sel.with_columns(to_float("DOCUMENTO"), pl.col("CELULAR").cast(pl.Utf8))
        sucre_sel  = sucre_sel.with_columns(to_float("DOCUMENTO"), pl.col("CELULAR").cast(pl.Utf8))
    """
    # ───────────────── 7 · CONCAT Y PARQUET ─────────────────────────────────────
    with timer("Concatenar"):
        personas = pl.concat([cerete_sel, sucre_sel])


    txt_jobs = [
        (BASE / "BDUA_PYM/CERETE/MAYO_2025/EPS0482133607052025_C.txt",   "CERETE", "CONTRIBUTIVO"),
        (BASE / "BDUA_PYM/CERETE/MAYO_2025/ESS2072133607052025_S.txt",   "CERETE", "SUBSIDIADO"),
        (BASE / "BDUA_PYM/SUCRE/MAYO_2025/EPS0482204207052025_C.txt",  "SUCRE",  "CONTRIBUTIVO"),
        (BASE / "BDUA_PYM/SUCRE/MAYO_2025/ESS2072204207052025_S.txt",  "SUCRE",  "SUBSIDIADO")
    ]

    dfs = []
    for fp, reg, regim in txt_jobs:
        with timer(f"Cargar {fp.name}"):
            dfs.append(cargar_archivos(fp, reg, regim))


    lista_bases = dfs

    with timer("Concatenar .txt"):
        otros_registros = pl.concat(dfs)

    # ── aquí seguirían los joins/transformaciones que haga tu script ──
    # ───────────────── 9 · PERSONAS_ACTUALIZADAS ────────────────────────────────
    with timer("Concatenar lista_bases"):
        personas_actualizadas = pl.concat(lista_bases)

    # ── 9.1 Eliminar columnas completamente vacías ─────────────────────────────
    with timer("Eliminar cols vacías"):
        keep = [
            c
            for c in personas_actualizadas.columns
            if personas_actualizadas.select(pl.col(c).null_count()).item() < personas_actualizadas.height
        ]
        personas_actualizadas = personas_actualizadas.select(keep)


    # ── 9.2 Formatear fecha V11 (dd/mm/yyyy) ────────────────────────────────────
    with timer("Parsear fecha column_11"):
        personas_actualizadas = personas_actualizadas.with_columns(
            pl.col("column_11").str.strptime(pl.Date, "%d/%m/%Y", strict=False)
        )

    # ── 9.3 Seleccionar y renombrar columnas de interés ────────────────────────
    sel_rename = {
        "column_5":  "TIPO_DOCUMENTO",
        "column_6":  "DOCUMENTO",
        "column_7":  "PRIMER_APELLIDO",
        "column_8":  "SEGUNDO_APELLIDO",
        "column_9":  "PRIMER_NOMBRE",
        "column_10": "SEGUNDO_NOMBRE",
        "column_11": "FECHA_NACIMIENTO",
        "column_12": "SEXO",
        "column_21": "ZONA",
        "column_34": "DIRECCION",
        "column_37": "CELULAR",
        "REGIMEN":  "REGIMEN",
        "REGIONAL": "REGIONAL",
        "column_39": "CORREO",
        "column_36": "TELEFONO",
        
    }

    with timer("Select + rename personas_actualizadas"):
        exprs = [pl.col(k).alias(v) for k, v in sel_rename.items() if k in personas_actualizadas.columns]
        personas_actualizadas = personas_actualizadas.select(exprs)

    # ── 9.4 Añadir columnas faltantes (NA) para que coincida con 'personas' ────
    faltantes = [c for c in personas.columns if c not in personas_actualizadas.columns]
    if faltantes:
        with timer("Añadir columnas NA"):
            personas_actualizadas = personas_actualizadas.with_columns([pl.lit(None).alias(c) for c in faltantes])
    #print(personas_actualizadas.head(10))

    # ── 9.5 Reordenar columnas al mismo orden de 'personas' ────────────────────
    personas_actualizadas = personas_actualizadas.select(personas.columns)

    doc_set = personas_actualizadas.select("DOCUMENTO").to_series()

    # ───────────────── 10 · MARCAR NOVEDAD EN 'personas' ───────────────────────
    with timer("Marcar NOVEDAD en personas"):
        personas = personas.with_columns(
            pl.when(pl.col("DOCUMENTO").is_in(doc_set))
            .then(pl.lit("No"))
            .otherwise(pl.lit("Sí"))
            .alias("NOVEDAD")
        )

    personas_actualizadas = personas_actualizadas.with_columns(
        [
            pl.col("DOCUMENTO"),
            pl.col("TELEFONO").cast(pl.Utf8, strict=False),
            pl.col("EDAD").cast(pl.Utf8, strict=False),
            pl.col("EDAD_AMD").cast(pl.Utf8, strict=False),
            pl.col("CURSO_VIDA").cast(pl.Utf8, strict=False),
            pl.col("FECHA_NACIMIENTO").cast(pl.Utf8, strict=False),
        ]
    )


    # ───────────────── 11 · NUEVOS REGISTROS ───────────────────────────────────

    doc_existentes = (
        personas
        .select(pl.col("DOCUMENTO"))  
        .to_series()
    )

    with timer("Filtrar nuevos pacientes"):
        nuevos_registros = (
            personas_actualizadas
            .filter(~pl.col("DOCUMENTO").is_in(doc_existentes))  
            .with_columns(pl.lit("No").alias("NOVEDAD"))
        )

    # ───────────────── 12 · UNIR Y DEDUPLICAR ──────────────────────────────────
    with timer("Concatenar y deduplicar"):
        """
        personas = (
            pl.concat([personas, nuevos_registros])
            .unique(subset=["DOCUMENTO"], keep="first")
        )"""
        personas = pl.concat([personas, nuevos_registros]).unique("DOCUMENTO")

    # ── 13.1  Ficha técnica SUCRE ───────────────────────────────────────────────
    with timer("Leer ficha técnica Sucre"):
        ficha_tecnica_sucre = sanitize_cols(
            read_excel_to_pl(NT / "Anexo N°19 Nota técnica PYM_SUCRE COPIA.xlsx")
            .pipe(drop_unnamed)
        )


    with timer("Procesar ficha Sucre"):
        ficha_tecnica_sucre = (
            ficha_tecnica_sucre
            .filter(pl.col("RUTA") == "PYM")
            .rename({
                "CURSO_VIDA":        "CURSO_VIDA",        
                "NOMBRE_TECNOLOGIA": "NOMBRE TECNOLOGIA", 
            })
        )

    # ── 13.2  Ficha técnica CERETÉ ─────────────────────────────────────────────
    with timer("Leer ficha técnica Cereté"):
        ficha_tecnica_cerete = (
            read_excel_to_pl_adv(NT / "Anexo 19 Nota tecnica.xlsx", skiprows=28, nrows=175)
            .pipe(sanitize_cols)
            .pipe(drop_unnamed)
        )

    with timer("Procesar ficha Cereté"):
        ficha_tecnica_cerete = (
            ficha_tecnica_cerete
            .filter(pl.col("RUTA") == "PYM")
            .rename({
                "CURSO_VIDA":        "CURSO_VIDA",
                "NOMBRE_TECNOLOGIA": "NOMBRE TECNOLOGIA",
            })
        )

    # ── 14  Pesonas Años ─────────────────────────────────────────────

    with timer("Calcular edad y CURSO_VIDA"):
        # 1) FECHA_NACIMIENTO → pandas Series de fechas
        fechas_pd = (
            personas
            .select(pl.col("FECHA_NACIMIENTO").str.strptime(pl.Date, "%Y-%m-%d", strict=False))
            .to_pandas()["FECHA_NACIMIENTO"]        # pandas.Series dtype datetime64[ns]
        )

        # 2) Aplicar age_metrics fila a fila → DataFrame pandas

        age_df_pd = fechas_pd.apply(age_metrics).apply(pd.Series)

        # 3)   • convierte a Polars
        #      • concatena horizontalmente (hstack)
        age_df_pl = pl.from_pandas(age_df_pd)
        age_cols = age_df_pl.columns

        personas = personas.drop(
            [c for c in age_cols if c in personas.columns]
        )

        # ── AHORA SÍ: añade las columnas de edad ───────────────────────────────────
        personas = personas.hstack(age_df_pl)

        # 4) Elimina métricas intermedias si no las necesitas
        personas = personas.drop([
            "EDAD_AÑOS", "EDAD_MESES_TOTALES", "EDAD_DIAS_TOTALES",
            "EDAD_MESES", "EDAD_DIAS"
        ])

# ───────────────── 16 · CRUCE FICHA TÉCNICA + PERSONAS ──────────────────────
    with timer("Preparar fichas técnicas"):
        ficha_tecnica_cerete = (
            ficha_tecnica_cerete
            .with_columns(pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False))
            .with_columns(pl.lit("CERETE").alias("REGIONAL"))
            .drop(pl.col("VALOR_REAL_AJUSTADO"))

        )

        ficha_tecnica_sucre = (
            ficha_tecnica_sucre
            .with_columns(pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False))
            .with_columns(pl.lit("SUCRE").alias("REGIONAL"))
            
        )
        
        fichas_unidas = pl.concat([ficha_tecnica_cerete, ficha_tecnica_sucre])

    with timer("Left-join personas ↔ fichas"):
        unificado = (
            personas
            .join(
                fichas_unidas,
                on=["CURSO_VIDA", "REGIONAL"],
                how="left"
            )
        .rename({"NOMBRE TECNOLOGIA": "NOMBRE_TECNOLOGIA"})    
        )

# ───────────────── 17 · Cargar reglas desde Parquet ─────────────────────────
    reglas_primera_infancia = pl.read_parquet(REGLAS / "reglas_primera_infancia.parquet")
    reglas_infancia         = pl.read_parquet(REGLAS / "reglas_infancia.parquet")
    reglas_adolescencia     = pl.read_parquet(REGLAS / "reglas_adolescencia.parquet")
    reglas_juventud         = pl.read_parquet(REGLAS / "reglas_juventud.parquet")
    reglas_adultez          = pl.read_parquet(REGLAS / "reglas_adultez.parquet")
    reglas_vejez            = pl.read_parquet(REGLAS / "reglas_vejez.parquet")

# ───────────────── 18 · Aplicar reglas a cada grupo ─────────────────────────
    with timer("Aplicar reglas por grupo"):
        unif_pi   = actualizar_actividades(unificado, reglas_primera_infancia)
        unif_inf  = actualizar_actividades(unificado, reglas_infancia)
        unif_ado  = actualizar_actividades(unificado, reglas_adolescencia)
        unif_juv  = actualizar_actividades(unificado, reglas_juventud)
        unif_adul = actualizar_actividades(unificado, reglas_adultez)
        unif_vej  = actualizar_actividades(unificado, reglas_vejez)

        unificado_general = pl.concat(
            [unif_pi, unif_inf, unif_ado, unif_juv, unif_adul, unif_vej]
        )
    
# ───────────────── 19 · Filtrar por sexo ─────────────────────────────────────
    activ_mujer = {
        "TAMIZAJE CANCER DE MAMA - EXAMEN CLINICO",
        "TAMIZAJE DE CÁNCER DE CUELLO UTERINO (ADN VPH )",
        "TAMIZAJE DE CÁNCER DE CUELLO UTERINO (CITOLOGIA )",
        "TAMIZAJE DE CÁNCER DE CUELLO UTERINO (TÉCNICAS DE INSPECCIÓN VISUAL CON ÁCIDO ACÉTICO Y LUGOL)",
        "PRUEBA DE EMBARAZO",
        "INSERCIÓN DE DISPOSITIVO INTRAUTERINO ANTICONCEPTIVO [DIU]",
        "INSERCIÓN DE ANTICONCEPTIVOS SUBDÉRMICOS",
        "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA",
        "SUMINISTRO DE ANTICONCEPTIVO ORAL O INYECTABLE",
        "VACUNACIÓN CONTRA EL VIRUS DE PAPILOMA HUMANO (VPH)"
    }

    activ_hombre = {"TAMIZAJE PARA CANCER DE PROSTATA TACTO RECTAL - (PSA)"}

    with timer("Filtrar por sexo"):
        unificado_general = (
            unificado_general
            .filter(
                ~(
                    (pl.col("SEXO") == "M") & (pl.col("NOMBRE_TECNOLOGIA").is_in(activ_mujer))
                )
                &
                ~(
                    (pl.col("SEXO") == "F") & (pl.col("NOMBRE_TECNOLOGIA").is_in(activ_hombre))
                )
            )
        )

# ───────────────── 20 · Seleccionar columnas finales ────────────────────────
    cols_finales = [
        "REGIONAL","TIPO_DOCUMENTO","DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
        "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
        "CURSO_VIDA","SEXO","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR",
        "CORREO","FINALIDAD","CODIGO_SERVICIO","SERVICIO","CUPS","NOMBRE_TECNOLOGIA",
        "frecuencia_meses","NOVEDAD"
    ]    

    unificado_general = unificado_general.select(cols_finales)

# ───────────────── 22 · FECHA_INGRESO y FECHA_FIN ───────────────────────────

    #  Serie con DOCUMENTOS de los pacientes nuevos
    doc_nuevos = nuevos_registros.select("DOCUMENTO").to_series()

    with timer("Añadir fechas de contrato"):
        BASE_PYM = (
            unificado_general
            # ── FECHA_INGRESO por regional ──────────────────────────────────────
            .with_columns(
                pl.when(pl.col("REGIONAL") ==  "CERETE").then(pl.lit("2025-02-01"))
                .when(pl.col("REGIONAL") ==  "SUCRE" ).then(pl.lit("2024-08-01"))
                .otherwise(None)
                .str.strptime(pl.Date, "%Y-%m-%d")
                .alias("FECHA_INGRESO")
            )
            # ── FECHA_FIN = FECHA_INGRESO + 1 año – 1 día ───────────────────────
            .with_columns(
                (pl.col("FECHA_INGRESO")
                .dt.offset_by("1y")              # +1 año
                - pl.duration(days=1)            # -1 día
                ).alias("FECHA_FIN")
            )
            # ── Sobrescribir FECHA_INGRESO para pacientes nuevos ────────────────
            .with_columns(
                pl.when(pl.col("DOCUMENTO").is_in(doc_nuevos))
                .then(pl.lit("2025-05-01").str.strptime(pl.Date, "%Y-%m-%d"))
                .otherwise(pl.col("FECHA_INGRESO"))
                .alias("FECHA_INGRESO")
            )
            # ── Recalcular FECHA_FIN para los nuevos (misma lógica) ─────────────
            .with_columns(
                (pl.col("FECHA_INGRESO")
                .dt.offset_by("1y")
                - pl.duration(days=1)
                ).alias("FECHA_FIN")
            )
        )

    # ───────────────── 24 · Concat reglas en una sola tabla ─────────────────────
    reglas_completas = pl.concat([
        reglas_primera_infancia, reglas_infancia, reglas_adolescencia,
        reglas_juventud, reglas_adultez, reglas_vejez
    ])

    # ───────────────── 25 · Añadir TIPO_EDAD y EDAD_VALOR numérico ──────────────
    reglas_completas = reglas_completas.with_columns([
        pl.when(pl.col("EDAD").str.contains("M"))
        .then(pl.lit("M")).otherwise(pl.lit("A"))
        .alias("TIPO_EDAD"),

        pl.col("EDAD").str.replace(" M", "").cast(pl.Int64).alias("EDAD_VALOR")
    ])

    # ───────────────── 26 · Agrupar y crear rango de edad ───────────────────────
    reglas_agrupadas = (
        reglas_completas
        .group_by(["NOMBRE_TECNOLOGIA", "REGIONAL", "TIPO_EDAD", "frecuencia_meses"])
        .agg([
            pl.col("EDAD").implode().alias("EDADES_LISTA"),          # ← aquí
            pl.col("EDAD_VALOR").implode().alias("VALORES")          # ← y aquí
        ])
    .with_columns(
        pl.when(pl.col("VALORES").list.len() == 1)
        .then(
            pl.when(pl.col("TIPO_EDAD") == "M")
                .then(pl.format("{} M", pl.col("VALORES").list.first()))
                .otherwise(pl.col("VALORES").list.first().cast(pl.Utf8))
        )
        .otherwise(
            pl.when(pl.col("TIPO_EDAD") == "M")
                .then(pl.format("{}-{} M",
                                pl.col("VALORES").list.min(),
                                pl.col("VALORES").list.max()))
                .otherwise(pl.format("{}-{}",
                                pl.col("VALORES").list.min(),
                                pl.col("VALORES").list.max()))
        )
        .alias("RANGO_EDAD")
    )
    .drop("VALORES")          # ya no se necesita la lista numérica
    )
    

    # ───────────────── 27 · Expandir (explode) para cruce individual ────────────
    with timer("reglas expandidas"):
        reglas_expandidas = (
            reglas_agrupadas
            .explode("EDADES_LISTA")          # 1 fila por edad
            .rename({"EDADES_LISTA": "EDAD"})
            .select("REGIONAL", "NOMBRE_TECNOLOGIA", "frecuencia_meses",
                    "EDAD", "RANGO_EDAD")
        )
    
    # ───────────────── 28 · SIMULACIÓN DE EDADES MENSUALES ────────────
    with timer("SIMULACIÓN DE EDADES MENSUALES"):
        cols_needed = ["DOCUMENTO","REGIONAL",
               "FECHA_NACIMIENTO","FECHA_INGRESO","FECHA_FIN"]

        bp_pd = BASE_PYM.select(cols_needed).to_pandas()

        lista_edades = []
        for _, row in bp_pd.iterrows():
            df_tmp = edades_durante_contrato(row.FECHA_NACIMIENTO,
                                            row.FECHA_INGRESO,
                                            row.FECHA_FIN)
            df_tmp["DOCUMENTO"] = row.DOCUMENTO
            df_tmp["REGIONAL"]  = row.REGIONAL
            df_tmp["FECHA_NACIMIENTO"]  = row.FECHA_NACIMIENTO
            df_tmp["FECHA_INGRESO"]  = row.FECHA_INGRESO
            df_tmp["FECHA_FIN"]  = row.FECHA_FIN
            lista_edades.append(df_tmp)

        edades_pacientes = pl.from_pandas(pd.concat(lista_edades, ignore_index=True))

        edades_validas = (
            reglas_expandidas
            .select("REGIONAL","EDAD")
            .unique()
        )

        edades_filtradas = edades_pacientes.join(
            edades_validas, how="inner", on=["REGIONAL","EDAD"]
        )

    # ───────────────── 29.1  Actividades por paciente y edad ────────────────────
    with timer("Unir edades ↔ reglas"):
        actividades_pacientes = (
            edades_filtradas
            .join(reglas_expandidas,
                on=["REGIONAL", "EDAD"],
                how="left")
            .filter(pl.col("NOMBRE_TECNOLOGIA").is_not_null())
            .select("DOCUMENTO","REGIONAL","NOMBRE_TECNOLOGIA",
                    "frecuencia_meses","EDAD","RANGO_EDAD")
        )

        # ───────────────── 29.2  Histórico de EDAD-que-tuvo por actividad ──────────
        # columnas con las que agruparemos todo el bloque
        hist1 = (
            actividades_pacientes
            .unique(["DOCUMENTO","REGIONAL","NOMBRE_TECNOLOGIA",
                    "frecuencia_meses","RANGO_EDAD","EDAD"])
            .group_by("DOCUMENTO","REGIONAL","NOMBRE_TECNOLOGIA",
                    "frecuencia_meses","RANGO_EDAD")
            .agg(pl.col("EDAD").sort().alias("EDADES_LISTA"))  # ← sigue siendo List
        )
        
        keys = ["DOCUMENTO", "REGIONAL", "NOMBRE_TECNOLOGIA", "frecuencia_meses"]

        # 29.3  Rango unificado por paciente + actividad
        hist_final = (
            hist1
            .explode("EDADES_LISTA")                 # 1 fila por edad
            .group_by(keys)
            .agg([
                pl.col("RANGO_EDAD").alias("RANGO_LIST"),   # List<String>
                pl.col("EDADES_LISTA").alias("EDAD_LIST")   # List<String>
            ])
            # 2️⃣  depurar listas y pasarlas a texto
            .with_columns([
                pl.col("RANGO_LIST")
                .list.unique()
                .list.sort()
                .list.join(", ")
                .alias("RANGO_EDAD"),

                pl.col("EDAD_LIST")
                .list.unique()
                .list.sort()
                .list.join(", ")
                .alias("EDAD_QUE_TUVO")
            ])
            .select(keys + ["RANGO_EDAD", "EDAD_QUE_TUVO"])
        )


        # ───────────────── 29.4  Añadir SEXO y filtrar incompatibles ────────────────
        sexo_pac = BASE_PYM.select("DOCUMENTO","SEXO").unique()
        hist_sexo = hist_final.join(sexo_pac, on="DOCUMENTO", how="left")

        hist_filtrado = (
            hist_sexo
            .filter(
                ~((pl.col("SEXO") == "M") & pl.col("NOMBRE_TECNOLOGIA").is_in(activ_mujer))
                &
                ~((pl.col("SEXO") == "F") & pl.col("NOMBRE_TECNOLOGIA").is_in(activ_hombre))
            )
        )

        vars_adic = (
            BASE_PYM.select(
                "DOCUMENTO","TIPO_DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
                "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
                "CURSO_VIDA","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR",
                "CORREO","NOVEDAD","FECHA_INGRESO","FECHA_FIN"
            ).unique("DOCUMENTO")
        )

        BAS_HISTORICA = hist_filtrado.join(vars_adic, on="DOCUMENTO", how="left")

        # ───────────────── 29.5  Añadir CUPS según tecnología + regional ────────────
        cups_ref = BASE_PYM.select("CUPS","NOMBRE_TECNOLOGIA","REGIONAL").unique()

        BAS_HISTORICA = BAS_HISTORICA.join(
            cups_ref, on=["NOMBRE_TECNOLOGIA","REGIONAL"], how="left"
        )

    with timer("Num Actividades - Motivo Cero"):
        # ── 1. Diccionarios Python equivalentes ─────────────────────────────────────
        contratos = {
            "SUCRE":  dict(inicio=date(2024, 8, 1), fin=date(2025, 7, 31)),
            "CERETE": dict(inicio=date(2025, 2, 1), fin=date(2026, 1, 31)),
        }

        rangos_actividades = {
            "ATENCIÓN EN SALUD POR ENFERMERIA": [
                (2, 3), (6, 8), (9, 11), (18, 23), (30, 35), (48, 59)
            ],
            "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA": [
                (1, 1), (4, 5), (12, 18), (24, 29), (36, 47), (60, 71)
            ],
            "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA": [(6, 71)],
            "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)":     [(12, 71)],
            "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA": [
                (1, 1), (2, 8)
            ],
            "SUPLEMENTACIÓN CON MICRONUTRIENTES": [(6, 8), (12, 18), (18, 23)],
            "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA": [(12, 71)],
        }

        # ── 2. Pasar BAS_HISTORICA a pandas para apply fila-a-fila ──────────────────
        bh_pd = BAS_HISTORICA.to_pandas()

        # ── aplicar y expandir a dos columnas ───────────────────────────────────────
        bh_pd[["NUM_ACTIVIDADES", "motivo_cero"]] = (
            bh_pd.apply(num_actividades, axis=1, result_type="expand")
        )

        # ── volver a Polars y guardar ───────────────────────────────────────────────
        BAS_HISTORICA = pl.from_pandas(bh_pd)    

        ## 30 · FECHA_TOPE, motivo_cero, actividad_num
        with timer("Fecha Tope, motivo cero, actividad num"):
            # ⇢ pandas para apply
            bh_pd = BAS_HISTORICA.to_pandas()

            for col in ["FECHA_NACIMIENTO", "FECHA_INGRESO", "FECHA_FIN"]:
                bh_pd[col] = pd.to_datetime(bh_pd[col], errors="coerce")

            # FECHA_TOPE, motivo_cero, actividad_num
            bh_pd[["fecha_tope", "razon_no_agendado", "actividad_num"]] = (
                bh_pd.apply(fecha_tope_py, axis=1, result_type="expand")
            )

            # duplicar filas si frecuencia = 6  (sub_actividad_num 1 y 2)
            bh_pd = bh_pd.loc[
                bh_pd.index.repeat(np.where(bh_pd.frecuencia_meses==6, 2, 1))
            ].assign(sub_actividad_num=lambda d:
                    d.groupby(level=0).cumcount()+1)

            # FECHA_DE_ATENCION
            bh_pd["FECHA_DE_ATENCION"] = bh_pd.apply(fecha_atencion_py, axis=1)

            # ajustar NUM_ACTIVIDADES cuando duplicamos
            mask = (bh_pd.frecuencia_meses==6) & (bh_pd.NUM_ACTIVIDADES==4)
            bh_pd.loc[mask,"NUM_ACTIVIDADES"] = 2

            # ⇢ de vuelta a Polars y guardar
            BAS_HISTORICA = pl.from_pandas(bh_pd) 




