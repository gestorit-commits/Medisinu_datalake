import polars as pl
from typing import Sequence
from src.data.extractor import sanitize_cols,drop_unnamed
from datetime import date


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
    HOY = date.today()
    # ── 1. Días totales entre hoy y nacimiento (enteros) ────────────────────
    dias_tot = (
        (pl.lit(HOY) - pl.col("FECHA_NACIMIENTO"))
        .dt.total_days()
        .floor()
        .cast(pl.Int64)
        .alias("EDAD_DIAS_TOTALES")
    )
    df = df.with_columns(dias_tot)

    # ── 2. Años y meses totales (exactos) ────────────────────────────────────
    # Años naturales (restamos 1 si el cumpleaños aún no llegó)
    df = df.with_columns(
        (
            pl.lit(HOY.year) - pl.col("FECHA_NACIMIENTO").dt.year()
            - (
                (pl.col("FECHA_NACIMIENTO").dt.month()  > HOY.month)
                | (
                    (pl.col("FECHA_NACIMIENTO").dt.month() == HOY.month)
                    & (pl.col("FECHA_NACIMIENTO").dt.day()   > HOY.day)
                )
            ).cast(pl.Int32)
        ).alias("EDAD_AÑOS")
    )

    # Meses totales = años*12 + diferencia de meses; corregimos si día > hoy.día
    df = df.with_columns(
        (
            pl.col("EDAD_AÑOS") * 12
            + (pl.lit(HOY.month) - pl.col("FECHA_NACIMIENTO").dt.month())
            - (pl.col("FECHA_NACIMIENTO").dt.day() > HOY.day).cast(pl.Int32)
        ).alias("EDAD_MESES_TOTALES")
    )

    # ── 3. Meses y días restantes usando aritmética modular ──────────────────
    df = df.with_columns([
        (pl.col("EDAD_MESES_TOTALES") % 12).alias("EDAD_MESES"),
        (
            pl.col("EDAD_DIAS_TOTALES")
            - pl.col("EDAD_MESES_TOTALES") * pl.lit(30.437)  # promedio mes
        ).round(0).cast(pl.Int32).alias("EDAD_DIAS"),
    ])

    # ── 4. Columnas visuales ─────────────────────────────────────────────────
    df = df.with_columns([
        pl.when(pl.col("EDAD_AÑOS") < 1)
          .then(pl.concat_str([
              pl.lit("0 años, "),
              pl.col("EDAD_MESES_TOTALES"), pl.lit(" meses, "),
              pl.col("EDAD_DIAS"),          pl.lit(" días"),
          ]))
          .otherwise(pl.concat_str([
              pl.col("EDAD_AÑOS"),  pl.lit(" años, "),
              pl.col("EDAD_MESES"), pl.lit(" meses, "),
              pl.col("EDAD_DIAS"),  pl.lit(" días"),
          ]))
          .alias("EDAD_AMD"),

        pl.when(pl.col("EDAD_AÑOS") < 3)
          .then(pl.concat_str([pl.col("EDAD_MESES_TOTALES"), pl.lit(" M")]))
          .otherwise(pl.col("EDAD_AÑOS").cast(pl.Utf8))
          .alias("EDAD"),
    ])

    # ── 5. Grupo de vida igual que en R ──────────────────────────────────────
    df = df.with_columns(
        pl.when(pl.col("EDAD_AÑOS") <= 5).then(pl.lit("PRIMERA_INFANCIA"))
          .when(pl.col("EDAD_AÑOS") <= 11).then(pl.lit("INFANCIA"))
          .when(pl.col("EDAD_AÑOS") <= 17).then(pl.lit("ADOLESCENCIA"))
          .when(pl.col("EDAD_AÑOS") <= 28).then(pl.lit("JUVENTUD"))
          .when(pl.col("EDAD_AÑOS") <= 59).then(pl.lit("ADULTEZ"))
          .otherwise(pl.lit("VEJEZ"))
          .alias("CURSO_VIDA")
    )

    # ── 6. Limpiar columnas intermedias ──────────────────────────────────────
    df = df.drop(
        "EDAD_AÑOS",
        "EDAD_MESES_TOTALES",
        "EDAD_DIAS_TOTALES",
        "EDAD_MESES",
        "EDAD_DIAS",
    )

    return df


def cruce_fichas_personas(personas,ficha_tecnica_cerete,ficha_tecnica_sucre) -> pl.DataFrame:
    ficha_tecnica_cerete.with_columns(
        pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False)
        )
    ficha_tecnica_sucre.with_columns(
        pl.col("CODIGO_SERVICIO").cast(pl.Utf8, strict=False)
        )
    print("sucre",ficha_tecnica_sucre.shape)
    print("cerete",ficha_tecnica_cerete.shape)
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