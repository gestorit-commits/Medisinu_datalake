import polars as pl
from typing import Sequence
from src.data.extractor import sanitize_cols,drop_unnamed, _build_rango_edad,_months_diff,_concat_sorted_unique
from dateutil.relativedelta import relativedelta
from datetime import date
from pathlib import Path

BASE = Path(__file__).parent.parent.parent.parent
OUT = BASE / "Salidas Por parte"

def date_transformation(df: pl.DataFrame, *, cols: Sequence[str]) -> pl.DataFrame:
    """
    Convierte columnas con el formato `d/m/Y h:m:s AM/PM`
    a 'YYYY-MM-DD HH:MM:SS'.  Valores vacíos → null.
    """
    return df.with_columns(
        [
            pl.col(c)
              .str.strptime(pl.Datetime, "%d/%m/%Y %I:%M %p", strict=False)
              .dt.strftime("%Y-%m-%d %H:%M:%S")
              .alias(c)
            for c in cols
        ]
    )

def transform_cerete(
    cerete: pl.DataFrame,
    datos_pacientes: pl.DataFrame,
) -> pl.DataFrame:
    """
    • Cambia nombres de columnas
    • Une teléfonos y conserva el primero disponible
    • Selecciona solo las columnas necesarias
    • Añade REGIONAL = 'CERETE'
    """
    cerete = cerete.rename({"bdic_afiliado": "DOCUMENTO"}).with_columns(
        pl.col("DOCUMENTO").cast(pl.Utf8, strict=False)
    )

    cerete = cerete.join(
        datos_pacientes.select(
            "DOCUMENTO", "TELEFONO_MOVIL", "TELEFONO1", "TELEFONO2"
        ),
        on="DOCUMENTO",
        how="left",
    )

    cerete = cerete.with_columns(
        pl.coalesce(
            ["TELEFONO_MOVIL", "TELEFONO1", "TELEFONO2"]
        ).alias("CELULAR")
    ).drop(["TELEFONO_MOVIL", "TELEFONO1", "TELEFONO2"])

    # 2.4 Selección y renombre finales
    cerete = cerete.select(
        TIPO_DOCUMENTO="bdic_tipo_doc_afiliado",
        DOCUMENTO="DOCUMENTO",
        PRIMER_APELLIDO="bdic_primer_apellido",
        SEGUNDO_APELLIDO="bdic_segundo_apellido",
        PRIMER_NOMBRE="bdic_primer_nombre",
        SEGUNDO_NOMBRE="bdic_segundo_nombre",
        FECHA_NACIMIENTO="bdif_nacimiento",
        EDAD="EDAD",
        EDAD_AMD="POBLACION",
        CURSO_VIDA="CURSO VIDA",
        SEXO="bdic_sexo",
        ZONA="bdic_zona",
        DIRECCION="bdic_direccion",
        CELULAR="CELULAR",
        REGIMEN="bdic_regimen",
    )
    cerete =cerete.with_columns(
                pl.col("DOCUMENTO").cast(pl.Float64, strict=False),
                pl.col("CELULAR").cast(pl.Utf8, strict=False),
            )

    cerete = cerete.with_columns(pl.lit("CERETE").alias("REGIONAL"))
    cerete = cerete.with_columns(pl.lit("").alias("CORREO"))
    cerete = cerete.with_columns(pl.lit("").alias("TELEFONO"))
    return cerete

def transform_sucre(sucre: pl.DataFrame) -> pl.DataFrame:
    """
    • Selecciona y renombra columnas
    • Convierte DOCUMENTO a numérico (double) y CELULAR a texto
    """
    sucre = (
        sucre.select(
            TIPO_DOCUMENTO="ACPC_TIPO_DOC_AFILIADO",
            DOCUMENTO="ACPC_AFILIADO",
            PRIMER_APELLIDO="AFIC_PRIMER_APELLIDO",
            SEGUNDO_APELLIDO="AFIC_SEGUNDO_APELLIDO",
            PRIMER_NOMBRE="AFIC_PRIMER_NOMBRE",
            SEGUNDO_NOMBRE="AFIC_SEGUNDO_NOMBRE",
            FECHA_NACIMIENTO="AFIF_NACIMIENTO",
            EDAD="EDAD",
            EDAD_AMD="POBLACION",
            CURSO_VIDA="CURSO VIDA",
            SEXO="AFIC_SEXO",
            ZONA="AFIC_ZONA",
            DIRECCION="AFIC_DIRECCION",
            CELULAR="AFIC_CELULAR",
            REGIMEN="AFIC_REGIMEN",
            REGIONAL="REGIONAL",
            CORREO="AFIC_CORREO",
            TELEFONO="AFIC_TELEFONO",
        )
        .with_columns(
            pl.col("DOCUMENTO").cast(pl.Float64, strict=False),
            pl.col("CELULAR").cast(pl.Utf8, strict=False),
        )
    )
    return sucre


def build_personas(
    cerete_raw: pl.DataFrame,
    datos_pacientes_cerete: pl.DataFrame,
    sucre_raw: pl.DataFrame,
) -> pl.DataFrame:
    cerete = transform_cerete(cerete_raw, datos_pacientes_cerete)
    sucre = transform_sucre(sucre_raw)

    # DOCUMENTO y CELULAR ya vienen en los tipos correctos
    personas = pl.concat([cerete, sucre], how="vertical")
    return personas


def build_personas_actualizadas(personas_actualizadas: pl.DataFrame, personas: pl.DataFrame) -> pl.DataFrame:  
    keep = [
            c
            for c in personas_actualizadas.columns
            if personas_actualizadas.select(pl.col(c).null_count()).item() < personas_actualizadas.height
        ]
    
    personas_actualizadas = personas_actualizadas.select(keep) 

    personas_actualizadas = personas_actualizadas.with_columns(
            pl.col("column_11").str.strptime(pl.Date, "%d/%m/%Y", strict=False)
        )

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
    exprs = [pl.col(k).alias(v) for k, v in sel_rename.items() if k in personas_actualizadas.columns]
    personas_actualizadas = personas_actualizadas.select(exprs)
    
    faltantes = [c for c in personas.columns if c not in personas_actualizadas.columns]
    if faltantes:
        personas_actualizadas = personas_actualizadas.with_columns([pl.lit(None).alias(c) for c in faltantes])
    
    personas_actualizadas = personas_actualizadas.select(personas.columns)
    
    doc_set = personas_actualizadas.select("DOCUMENTO").to_series()

    personas_actualizadas = personas_actualizadas.with_columns(pl.col("DOCUMENTO").cast(pl.Int64, strict=False))
    personas_actualizadas = personas_actualizadas.with_columns(pl.col("DOCUMENTO").cast(pl.Utf8, strict=False))
    
    personas = personas.with_columns(pl.col("DOCUMENTO").cast(pl.Int64, strict=False),
                                     pl.col("FECHA_NACIMIENTO").cast(pl.Date, strict=False),
                                     pl.col("EDAD").cast(pl.Utf8, strict=False))
    
    personas = personas.with_columns(pl.col("DOCUMENTO").cast(pl.Utf8, strict=False))
    
    personas = personas.with_columns( 
    pl.when(pl.col("DOCUMENTO").is_in(doc_set))
    .then(pl.lit("No"))
    .otherwise(pl.lit("Sí"))
    .alias("NOVEDAD")
    )
    
    doc_existentes = (
    personas
    .select(pl.col("DOCUMENTO"))  
    .to_series()
    )

    nuevos_registros = (
        personas_actualizadas
        .filter(~pl.col("DOCUMENTO").is_in(doc_existentes))  
        .with_columns(pl.lit("No").alias("NOVEDAD"))
    )

    nuevos_registros.write_parquet(OUT / "nuevos_registros.parquet")

    personas = pl.concat([personas, nuevos_registros]).unique("DOCUMENTO")

    return personas

def ficha_tecnica(ficha_tecnica_sucre,ficha_tecnica_cerete) -> tuple[pl.DataFrame,pl.DataFrame]:
    ficha_tecnica_sucre = ficha_tecnica_sucre.pipe(sanitize_cols)
    ficha_tecnica_sucre = ficha_tecnica_sucre.pipe(drop_unnamed)
    ficha_tecnica_cerete = ficha_tecnica_cerete.pipe(sanitize_cols)
    ficha_tecnica_cerete = ficha_tecnica_cerete.pipe(drop_unnamed)
    
    ficha_tecnica_sucre = (
        ficha_tecnica_sucre
        .filter(pl.col("RUTA") == "PYM")
    )

    ficha_tecnica_cerete = (
        ficha_tecnica_cerete
        .filter(pl.col("RUTA") == "PYM")
    )

    ficha_tecnica_cerete = (
        ficha_tecnica_cerete
        .with_columns(pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False))
        .with_columns(pl.lit("CERETE").alias("REGIONAL"))
    )

    ficha_tecnica_cerete = ficha_tecnica_cerete.drop("VALOR_REAL_AJUSTADO")

    ficha_tecnica_sucre = (
        ficha_tecnica_sucre
        .with_columns(pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False))
        .with_columns(pl.lit("SUCRE").alias("REGIONAL"))
        
    )    

    return ficha_tecnica_sucre,ficha_tecnica_cerete

def ajusta_edad_grupo_vida(df: pl.DataFrame) -> pl.DataFrame:
    
    hoy = date.today()

    # Convertir a listas para aplicar cálculo preciso por fila
    fechas = df.select("FECHA_NACIMIENTO").to_series().to_list()
    edades = []
    edades_amd = []
    edades_str = []
    cursos = []

    for fecha in fechas:
        if fecha is None:
            edades.append(None)
            edades_amd.append(None)
            edades_str.append(None)
            cursos.append(None)
            continue

        delta = relativedelta(hoy, fecha)
        años, meses, días = delta.years, delta.months, delta.days

        # EDAD para <3 años → "M", caso contrario → años como string
        if años < 3:
            edad_str = f"{años * 12 + meses} M"
        else:
            edad_str = str(años)

        edad_amd = f"{años} años, {meses} meses, {días} días"

        # CURSO VIDA según regla de R
        if años <= 5:
            curso = "PRIMERA_INFANCIA"
        elif años <= 11:
            curso = "INFANCIA"
        elif años <= 17:
            curso = "ADOLESCENCIA"
        elif años <= 28:
            curso = "JUVENTUD"
        elif años <= 59:
            curso = "ADULTEZ"
        else:
            curso = "VEJEZ"

        edades.append(edad_str)
        edades_amd.append(edad_amd)
        cursos.append(curso) 

    df = df.with_columns([
        pl.Series("EDAD", edades),
        pl.Series("EDAD_AMD", edades_amd),
        pl.Series("CURSO_VIDA", cursos),
    ])

    return df


def cruce_fichas_personas(personas,ficha_tecnica_cerete,ficha_tecnica_sucre) -> pl.DataFrame:
    ficha_tecnica_cerete.with_columns(
        pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False)
        )
    ficha_tecnica_sucre.with_columns(
        pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False)
        )

    # ───────────────────────── 2. Unir CERETE + SUCRE con etiqueta regional ────────
    ficha_tecnica_all = pl.concat(
        [
            ficha_tecnica_cerete.with_columns(pl.lit("CERETE").alias("REGIONAL")),
            ficha_tecnica_sucre .with_columns(pl.lit("SUCRE").alias("REGIONAL")),
        ],
        how="vertical",
        rechunk=True,        
    )

    # ───────────────────────── 3. LEFT JOIN con personas ───────────────────────────
    unificado = personas.join(
        ficha_tecnica_all,
        on=["CURSO_VIDA", "REGIONAL"],
        how="left",
    )

    return unificado

def unificado_general(unif_pi,unif_inf,unif_ado,unif_juv,unif_adul,unif_vej) -> pl.DataFrame:
    
    unificado_general = pl.concat(
        [unif_pi, unif_inf, unif_ado, unif_juv, unif_adul, unif_vej]
    )   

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


    unificado_general = (
        unificado_general
        .filter(
            ~((pl.col("SEXO") == "M") & (pl.col("NOMBRE_TECNOLOGIA").is_in(activ_mujer)))
            &
            ~((pl.col("SEXO") == "F") & (pl.col("NOMBRE_TECNOLOGIA").is_in(activ_hombre)))
        )
    )        
    cols_finales = [
        "REGIONAL","TIPO_DOCUMENTO","DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
        "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
        "CURSO_VIDA","SEXO","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR",
        "CORREO","FINALIDAD","CODIGO_SERVICIO","SERVICIO","CUPS","NOMBRE_TECNOLOGIA",
        "frecuencia_meses","NOVEDAD"
    ]

    unificado_general = unificado_general.select(cols_finales)     

    return unificado_general

def fechas_contratos (unificado_general) -> pl.DataFrame:
    
    nuevos_registros = pl.read_parquet(OUT / "nuevos_registros.parquet")
    doc_nuevos = nuevos_registros.select("DOCUMENTO").to_series()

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

    nuevos_registros = Path( OUT / "nuevos_registros.parquet")
    if nuevos_registros.exists():
        nuevos_registros.unlink()
        print(f"El archivo {nuevos_registros} ha sido eliminado.")
    else:
        print(f"El archivo {nuevos_registros} no existe.")

    return BASE_PYM

def construccion_historico_actividades(reglas_primera_infancia,reglas_infancia,reglas_adolescencia,reglas_juventud,reglas_adultez,reglas_vejez) -> pl.DataFrame:

    reglas_completas = pl.concat([
    reglas_primera_infancia, reglas_infancia, reglas_adolescencia,
    reglas_juventud, reglas_adultez, reglas_vejez
    ])

    reglas_completas = reglas_completas.with_columns([
    pl.when(pl.col("EDAD").str.contains("M"))
    .then(pl.lit("M")).otherwise(pl.lit("A"))
    .alias("TIPO_EDAD"),
    pl.col("EDAD").str.replace(" M", "").cast(pl.Int64).alias("EDAD_VALOR")
    ])

    reglas_agrupadas = (
        reglas_completas
        .group_by(
            "NOMBRE_TECNOLOGIA",
            "REGIONAL",
            "TIPO_EDAD",
            "frecuencia_meses"
        )
        .agg(
            pl.col("EDAD").alias("EDADES_LISTA")   # ← Polars la devuelve como lista
        )
        .with_columns(
            pl.struct(["EDADES_LISTA", "TIPO_EDAD"]).map_elements(
                lambda s: _build_rango_edad(s["EDADES_LISTA"], s["TIPO_EDAD"])
            ).alias("RANGO_EDAD")
        )
    )

    reglas_expandidas =  (      
        reglas_agrupadas
            .explode("EDADES_LISTA")                          # unnest
            .rename({"EDADES_LISTA": "EDAD"})                 # rename
            .select(                                          # select final
                "REGIONAL",
                "NOMBRE_TECNOLOGIA",
                "frecuencia_meses",
                "EDAD",
                "RANGO_EDAD",
            )
        )
    reglas_expandidas.write_parquet(OUT / "reglas_expandidas.parquet")
    return reglas_expandidas

def simulacion_edades_mensuales(base_pym: pl.DataFrame,
                                reglas_expandidas: pl.DataFrame) -> pl.DataFrame:

    # catálogo EDAD-REGIONAL válido
    edades_validas = (
        reglas_expandidas
        .select("REGIONAL", "EDAD")
        .unique()
    )

    edades_pac = (
        base_pym
        .select(
            "DOCUMENTO", "REGIONAL",
            "FECHA_NACIMIENTO", "FECHA_INGRESO", "FECHA_FIN"
        )
        # lista de fechas mes-a-mes, fila por fila
        .with_columns(
            pl.struct(["FECHA_INGRESO", "FECHA_FIN"]).map_elements(
                lambda s: [
                    d for i in range(_months_diff(s["FECHA_INGRESO"], s["FECHA_FIN"]))
                    if (d := s["FECHA_INGRESO"] + relativedelta(months=i)) <= s["FECHA_FIN"]
                ],
                return_dtype=pl.List(pl.Date)
            ).alias("FECHAS_MES")
        )
        .explode("FECHAS_MES")                         # unnest
        .rename({"FECHAS_MES": "FECHA"})
        # edad en meses naturales
        .with_columns(
            (
                (pl.col("FECHA").dt.year() - pl.col("FECHA_NACIMIENTO").dt.year()) * 12
                + (pl.col("FECHA").dt.month() - pl.col("FECHA_NACIMIENTO").dt.month())
                - (pl.col("FECHA").dt.day() < pl.col("FECHA_NACIMIENTO").dt.day()).cast(pl.Int32)
            ).alias("EDAD_MESES")
        )
        .with_columns(
            pl.when(pl.col("EDAD_MESES") < 36)
              .then(pl.concat_str([pl.col("EDAD_MESES"), pl.lit(" M")]))
              .otherwise(
                  (pl.col("EDAD_MESES") / 12).floor().cast(pl.Int32).cast(pl.Utf8)
              )
              .alias("EDAD")
        )
        .select("DOCUMENTO", "REGIONAL", "FECHA_NACIMIENTO","FECHA_INGRESO","FECHA_FIN","FECHA", "EDAD")
    )

    edades_filtradas =  edades_pac.join(edades_validas, on=["REGIONAL", "EDAD"], how="semi")

    edades_filtradas.write_parquet(OUT/"edadesfiltradas.parquet")
    return edades_filtradas

def cruce_actividades_construccion_final(edades_filtradas: pl.DataFrame,reglas_expandidas: pl.DataFrame,BASE_PYM: pl.DataFrame) -> pl.DataFrame:

    # ── 1. Unir edades ↔ reglas y quedarnos con actividades válidas ──────────
    actividades_pacientes = (
        edades_filtradas
        .join(reglas_expandidas, on=["REGIONAL", "EDAD"], how="left")
        .filter(pl.col("NOMBRE_TECNOLOGIA").is_not_null())
        .select(
            "DOCUMENTO", "REGIONAL", "NOMBRE_TECNOLOGIA",
            "frecuencia_meses", "EDAD", "RANGO_EDAD"
        )
    )
    
    # ── 2. Historial de EDAD por paciente‑actividad ──────────────────────────
    historico_actividades = (
        actividades_pacientes
        # a) quitar duplicados exactos (equivalente a summarise(drop))
        .unique(["DOCUMENTO", "REGIONAL", "NOMBRE_TECNOLOGIA",
                 "frecuencia_meses", "RANGO_EDAD", "EDAD"])
        # b) agrupar para concatenar EDAD
        .group_by("DOCUMENTO", "REGIONAL", "NOMBRE_TECNOLOGIA",
                  "frecuencia_meses", "RANGO_EDAD")
        .agg(
            pl.col("EDAD")
              .map_elements(_concat_sorted_unique, return_dtype=pl.Utf8)
              .alias("EDAD_QUE_TUVO")
        )
    )
    # ── 3. Combinar rangos de edad (por si hubo más de uno) ──────────────────
    historico_final = (
        historico_actividades
        .group_by("DOCUMENTO", "REGIONAL", "NOMBRE_TECNOLOGIA", "frecuencia_meses")
        .agg([
            pl.col("RANGO_EDAD")
              .map_elements(_concat_sorted_unique, return_dtype=pl.Utf8)
              .alias("RANGO_EDAD"),

            pl.col("EDAD_QUE_TUVO")
              .map_elements(
                  lambda lst: _concat_sorted_unique(
                      sum((e.split(", ") for e in lst), [])
                  ),
                  return_dtype=pl.Utf8
              )
              .alias("EDAD_QUE_TUVO")
        ])
    )
    # ── 4. Añadir SEXO y filtrar actividades según género ────────────────────
    sexo_pacientes = BASE_PYM.select("DOCUMENTO", "SEXO").unique()

    historico_final_sexo = historico_final.join(
        sexo_pacientes, on="DOCUMENTO", how="left"
    )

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

    historico_final_filtrado = (
        historico_final_sexo
        .filter(
            ~(
                (pl.col("SEXO") == "M")
                & (pl.col("NOMBRE_TECNOLOGIA").is_in(list(activ_mujer)))
            )
            & ~(
                (pl.col("SEXO") == "F")
                & (pl.col("NOMBRE_TECNOLOGIA").is_in(list(activ_hombre)))
            )
        )
    )
    # ── 5. Variables adicionales únicas por paciente ────────────────────────
    variables_adic = (
        BASE_PYM
        .select(
            "DOCUMENTO", "TIPO_DOCUMENTO", "PRIMER_APELLIDO", "SEGUNDO_APELLIDO",
            "PRIMER_NOMBRE", "SEGUNDO_NOMBRE", "FECHA_NACIMIENTO", "EDAD",
            "EDAD_AMD", "CURSO_VIDA", "ZONA", "REGIMEN", "DIRECCION",
            "TELEFONO", "CELULAR", "CORREO", "NOVEDAD",
            "FECHA_INGRESO", "FECHA_FIN"
        )
        .unique("DOCUMENTO")
    )

    bas_historica = historico_final_filtrado.join(
        variables_adic, on="DOCUMENTO", how="left"
    )

    # ── 6. Añadir CUPS usando NOMBRE_TECNOLOGIA + REGIONAL ───────────────────
    cups_lookup = (
        BASE_PYM.select("CUPS", "NOMBRE_TECNOLOGIA", "REGIONAL").unique()
    )

    bas_historica = bas_historica.join(
        cups_lookup, on=["NOMBRE_TECNOLOGIA", "REGIONAL"], how="left"
    )

    print(bas_historica.shape)
    print(bas_historica)
    return bas_historica    

