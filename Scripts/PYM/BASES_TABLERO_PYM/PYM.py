# ─────────────────────────── 0 · IMPORTS Y RUTAS ────────────────────────────
from pathlib import Path
import pandas as pd          # sólo para leer .xlsx
import polars as pl          # todo el procesamiento pesado
import time
from contextlib import contextmanager
from datetime import date
from dateutil.relativedelta import relativedelta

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

    # ───────────────── 8 · FUNCIÓN CARGAR_ARCHIVOS (TXT → Polars) ───────────────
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
    reglas_expandidas = (
        reglas_agrupadas
        .explode("EDADES_LISTA")          # 1 fila por edad
        .rename({"EDADES_LISTA": "EDAD"})
        .select("REGIONAL", "NOMBRE_TECNOLOGIA", "frecuencia_meses",
                "EDAD", "RANGO_EDAD")
    )

    # ───────────────── 28 · Guardar Parquet ─────────────────────────────────────
    reglas_expandidas.write_parquet(
        OUT / "reglas_expandidas_python.parquet",
        compression="zstd"
    )

    print("✅ reglas_expandidas:", OUT / "reglas_expandidas.parquet")


