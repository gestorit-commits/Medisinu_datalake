import polars as pl
from typing import Sequence, Dict, Any, Optional, List
from src.data.extractor import sanitize_cols,drop_unnamed, _build_rango_edad, \
                                _months_diff,_concat_sorted_unique,read_plantillas_citas, \
                                _parse_fecha,_parse_ddmmyyyy, _leer_archivos_medicamentos, _coerce_to_date
                                
from dateutil import parser as dt_parser
from dateutil.relativedelta import relativedelta
from datetime import date, timedelta
from pathlib import Path
import re

pl.Config.set_engine_affinity("streaming")

BASE = Path(__file__).parent.parent.parent.parent
OUT = BASE / "Salidas Por parte"

MAP_EXAMENES = {
    # --- Enfermería ---
    "ATENCION DE SALUD POR ENFERMERIA INFANCIA DE 6 A 11 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION DE SALUD POR ENFERMERIA INFANCIA 6 A 11 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION EN SALUD POR ENFEMERIA MATERNO PERINATAL":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION DE SALUD POR ENFERMERIA MATERNO PERINATAL":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION DE SALUD POR ENFERMERIA PRIMERA INFANCIA MENORES DE 6 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION POR ENFERMERIA PRIMERA INFANCIA MENORES DE 6 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCION EN SALUD POR ENFERMERIA ADOLECENTE 12 Y 17 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ATENCIONES EN SALUD POR ENFERMERIA ADOLECENTE 12 Y 17 AÑOS":
    "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ENFERMERIA": "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ENFERMERIA.": "ATENCIÓN EN SALUD POR ENFERMERIA",
    "ENFERMERIA PROGRAMAS": "ATENCIÓN EN SALUD POR ENFERMERIA",

    # --- Medicina general ---
    "ATENCION EN SALUD POR MEDICINA GENERAL (ATENCION PRECONCEPCIONAL)":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL ADULTEZ 29 A 59 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL EN ADOLESCENTES DE 12 A 17 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL INFANCIA DE 6 A 11 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL JUVENTUD 18 A 28 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL VEJEZ MAYORES DE 60 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL PRIMERA INFANCIA HASTA 6 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "ATENCION EN SALUD POR MEDICINA GENERAL PRIMERA INFANCIA  HASTA 6 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICINA GENERAL": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICINA GENERAL.": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICINA GENERAL (MATERNO PERINATAL)": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICO GENERAL (MATERNO PERINATAL)": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICINA GENERAL PROGRAMAS": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
    "MEDICO EXPERTO": "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",

    # --- Odontología ---
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL DE VEJEZ DE 60 AÑOS O MAS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL EN ADOLESCENTES DE 12 A 17 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL EN ADULTEZ DE 29 A 59 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL JUVENTUD DE 18 A 28 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL POR INFANCIA DE 6 A 11 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL POR INFANCIA DE 6 A 11 AÑOS.":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL POR PRIMERA INFANCIA DE 0 A 5 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA GENERAL POR PRIMERA INFANCIA 0 A 5 AÑOS":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ATENCION EN SALUD POR ODONTOLOGIA MATERNO PERINATAL":
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ODONTOLOGIA GENERAL": "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",
    "ODONTOLOGIA GENERAL.": "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA",

    # --- Asesoría en anticoncepción ---
    "ATENCION POR ENFERMERIA PARA ASESORIA EN ANTICONCEPCION ADULTEZ 29 A 59 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR ENFERMERIA PARA ASESORIA EN ANTICONCEPCION JUVENTUD (18 A 28 AÑOS)":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR ENFERMERIA PARA ASESORIA ANTICONCEPCION ADOLESCENCIA 12 A 17 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR MEDICINA GENERAL PARA ASESORIA ANTICONCEPCION (12-17 AÑOS)":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR MEDICINA GENERAL PARA ASESORIA EN ANTICONCEPCION ADULTEZ 29 A 59 AÑOS":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR MEDICINA GENERAL PARA ASESORIA EN ANTICONCEPCION JUVENTUD (18 A 28 AÑOS)":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    "ATENCION POR MEDICINA GENERAL PARA ASESORIA ANTICONCEPCION ADOLESCENCIA (12 A 17 AÑOS )":
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL PARA LA ASESORÍA EN ANTICONCEPCIÓN",
    }

cols_base = [
        "DOCUMENTO","REGIONAL","NOMBRE_TECNOLOGIA","frecuencia_meses","RANGO_EDAD",
        "EDAD_QUE_TUVO","SEXO","TIPO_DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
        "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
        "CURSO_VIDA","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR","CORREO",
        "NOVEDAD","FECHA_INGRESO","FECHA_FIN","CUPS","num_actividades","motivo_cero",
        "fecha_tope","razon_no_agendado","actividad_num","sub_actividad_num",
        "FECHA_DE_ATENCION"
    ]

MAP_LABS = {
    "COLESTEROL DE ALTA DENSIDAD": "COLESTEROL DE ALTA DENSIDAD",
    "COLESTEROL DE BAJA DENSIDAD LDL ": "COLESTEROL DE BAJA DENSIDAD SEMIAUTOMATIZADO",
    "COLESTEROL TOTAL": "COLESTEROL TOTAL",
    "CREATININA EN SUERO U OTROS FLUIDOS": "CREATININA EN SUERO U OTROS FLUIDOS",
    "GLUCOSA EN SUERO U OTRO FLUIDO DIFERENTE A ORINA": "GLUCOSA EN SUERO U OTRO FLUIDO DIFERENTE A ORINA",
    "GONADOTROPINA CORIONICA SUBUNIDAD BETA CUALITATIVA PRUEBA DE EMB": "PRUEBA DE EMBARAZO",
    "Hepatitis B ANTICUERPOS CENTRAL Ig M ANTI-CORE HBC-M SEMIAUTOMAT": "PRUEBA RÁPIDA PARA HEPATITIS B",
    "Virus de Inmunodeficiencia Humana 1 Y 2 ANTICUERPOS": "PRUEBA RAPIDA PARA VIH",
    "Treponema pallidum ANTICUERPOS (PRUEBA TREPONEMICA) MANUAL O SEM": "PRUEBA RAPIDA TREPONEMICA",
    "TOMA NO QUIRURGICA DE MUESTRA O TEJIDO VAGINAL PARA ESTUDIO CITO": "TAMIZAJE DE CÁNCER DE CUELLO UTERINO (CITOLOGIA )",
    "ANTIGENO ESPECIFICO DE PROSTATA SEMIAUTOMATIZADO O AUTOMATIZADO": "TAMIZAJE PARA CANCER DE PROSTATA TACTO RECTAL - (PSA)",
    "TRIGLICERIDOS": "TRIGLICÉRIDOS",
    "UROANALISIS": "UROANÁLISIS",
    "SANGRE OCULTA EN MATERIA FECAL (DETERMINACIÓN DE HEMOGLOBINA HUM": "TAMIZAJE PARA CANCER DE COLON - SANGRE OCULTA EN HECES",
    "HEMOGLOBINA": "TAMIZAJE PARA ANEMIA -HEMOGLOBINA",
    "HEMATOCRITO": "TAMIZAJE PARA ANEMIA -HEMOGLOBINA - HEMATOCRITO",
}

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

def simulacion_edades_mensuales(base_pym,
                                reglas_expandidas) -> pl.DataFrame:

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

def cruce_actividades_construccion_final(edades_filtradas,reglas_expandidas,BASE_PYM) -> pl.DataFrame:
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

    return bas_historica    

# ────────────────────────── contratos y rangos ──────────────────────────────
contratos: Dict[str, Dict[str, date]] = {
    "SUCRE":  {"inicio": date(2024, 8, 1),  "fin": date(2025, 7, 31)},
    "CERETE": {"inicio": date(2025, 2, 1),  "fin": date(2026, 1, 31)},
}

RANGOS_ACT: Dict[str, Sequence[Sequence[int]]] = {
    "ATENCIÓN EN SALUD POR ENFERMERIA": [
        (2, 3), (6, 8), (9, 11), (18, 23), (30, 35), (48, 59)
    ],
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA": [
        (1, 1), (4, 5), (12, 18), (24, 29), (36, 47), (60, 71)
    ],
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA": [(6, 71)],
    "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)":      [(12, 71)],
    "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA": [
        (1, 1), (2, 8)
    ],
    "SUPLEMENTACIÓN CON MICRONUTRIENTES": [(6, 8), (12, 18), (18, 23)],
    "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA": [(12, 71)],
}

rangos_actividades: dict[str, list[tuple[int, int]]] = {
    "ATENCIÓN EN SALUD POR ENFERMERIA": [(2, 3), (6, 8), (9, 11), (18, 23), (30, 35), (48, 59)],
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA": [(1, 1), (4, 5), (12, 18), (24, 29), (36, 47), (60, 71)],
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA": [(6, 71)],
    "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)":      [(12, 71)],
    "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA": [(1, 1), (2, 8)],
    "SUPLEMENTACIÓN CON MICRONUTRIENTES": [(6, 8), (12, 18), (18, 23)],
    "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA": [(12, 71)],
}

def aux_actividades_por_paciente(edades_obj: str | None,
              freq: int | None,
              nombre: str | None,
              doc: str) -> dict[str, Any]:
    """Devuelve dict con num_actividades y motivo_cero (o None)."""

    if edades_obj is None or freq is None or nombre is None:
        return {"num_actividades": 0,
                "motivo_cero": f"Datos faltantes para {doc}"}

    # separar edades
    edades = [e.strip() for e in edades_obj.split(",") if e.strip()]
    if not edades:
        return {"num_actividades": 0,
                "motivo_cero": f"EDAD_QUE_TUVO vacía para {doc}"}

    # listas numéricas
    meses = [int(e[:-2]) for e in edades if e.endswith("M")]
    anios = [int(e)      for e in edades if e.isdigit()]

    # pasar años a meses
    meses += [a * 12 for a in anios]
    meses = sorted(set(meses))

    # reglas por actividad
    rangos = RANGOS_ACT.get(nombre)
    mult = 2 if freq == 6 else 1          # igual que case_when de R

    if meses and rangos:
        coinc = sum(
            any(r[0] <= m <= r[1] for m in meses) for r in rangos
        )
        coinc = coinc or 1                # al menos 1
        return {"num_actividades": coinc * mult, "motivo_cero": None}

    # caso “sin rangos” o “solo años”
    return {"num_actividades": mult,
            "motivo_cero": (None if rangos else
                            f"")}

def actividades_por_paciente(bas_historica) -> pl.DataFrame:
    """
    Añade NUM_ACTIVIDADES y (opcional) MOTIVO_CERO a BAS_HISTORICA.
    Asume que FECHA_* ya están en dtype Date.
    """
    bas_historica = (
        bas_historica
            .with_columns(
                pl.struct([
                    "EDAD_QUE_TUVO", "frecuencia_meses",
                    "NOMBRE_TECNOLOGIA", "DOCUMENTO"
                ])
                .map_elements(
                    lambda s: aux_actividades_por_paciente(
                        s["EDAD_QUE_TUVO"],
                        s["frecuencia_meses"],
                        s["NOMBRE_TECNOLOGIA"],
                        s["DOCUMENTO"]
                    ),
                    return_dtype=pl.Struct([
                        pl.Field("num_actividades", pl.Int64),
                        pl.Field("motivo_cero",     pl.Utf8),
                    ])
                )
                .alias("RESULT")
            )
            .unnest("RESULT") 
        )
    bas_historica.write_parquet(OUT/"bas_historica.parquet")
    return bas_historica

def _parse_edades(edades_raw: str):
    """Devuelve dos listas (meses, años) ya convertidas a enteros."""
    if edades_raw is None:
        return [], []

    tokens = re.split(r",\s*", edades_raw.strip())
    meses = [int(re.sub(r"\s*M$", "", t)) for t in tokens if re.search(r"M$", t)]
    anios = [int(t) for t in tokens if re.fullmatch(r"\d+", t)]
    return meses, anios

def _sumar_meses(fecha: date, n: int) -> date:
    """Suma n meses a una fecha y devuelve date (día menos 1 al final, si procede)."""
    return fecha + relativedelta(months=n) - timedelta(days=1)

def _sumar_anios(fecha: date, n: int) -> date:
    return fecha + relativedelta(years=n) - timedelta(days=1)

def calcular_fecha_tope(
    FECHA_NACIMIENTO: date,
    EDAD: str | int | None,
    EDAD_QUE_TUVO: str | None,
    num_actividades: int,
    NOMBRE_TECNOLOGIA: str,
    DOCUMENTO: str,
    inicio_contrato: date,
    fin_contrato: date,
) -> list[dict]:
    """
    Devuelve una lista de dicts con keys:
        - fecha_tope        (date | None)
        - razon_no_agendado (str | None)
        - actividad_num     (int | None)
    """
    resultados: list[dict] = []

    # ------------------------------------------------------------------
    # Validaciones iniciales
    # ------------------------------------------------------------------
    campos_oblig = [
        niveles
        for niveles in (
            EDAD_QUE_TUVO,
            num_actividades,
            NOMBRE_TECNOLOGIA,
            FECHA_NACIMIENTO,
            EDAD,
        )
        if niveles is None
    ]
    if campos_oblig:
        return [
            {
                "fecha_tope": None,
                "razon_no_agendado": "Datos faltantes o fecha_nacimiento/edad_actual inválida",
                "actividad_num": None,
            }
        ]

    if not isinstance(inicio_contrato, date) or not isinstance(fin_contrato, date):
        return [
            {
                "fecha_tope": None,
                "razon_no_agendado": "inicio_contrato o fin_contrato no son Date",
                "actividad_num": None,
            }
        ]

    # ------------------------------------------------------------------
    # Edad actual: ¿meses o años?
    # ------------------------------------------------------------------
    es_meses = False
    if isinstance(EDAD, str) and re.search(r"\s*M$", EDAD):
        edad_actual_num = int(re.sub(r"\s*M$", "", EDAD))
        es_meses = True
    else:
        try:
            edad_actual_num = int(EDAD) # type: ignore
        except (TypeError, ValueError):
            return [
                {
                    "fecha_tope": None,
                    "razon_no_agendado": "EDAD no se pudo convertir a número",
                    "actividad_num": None,
                }
            ]

    # ------------------------------------------------------------------
    # Descomponer EDAD_QUE_TUVO
    # ------------------------------------------------------------------
    edades_meses, edades_anios = _parse_edades(EDAD_QUE_TUVO) # type: ignore
    if not (edades_meses or edades_anios):
        return [
            {
                "fecha_tope": None,
                "razon_no_agendado": "EDAD_QUE_TUVO vacía o inválida",
                "actividad_num": None,
            }
        ]

    rangos = rangos_actividades.get(NOMBRE_TECNOLOGIA)
    actividad_en_rangos = rangos is not None

    # ------------------------------------------------------------------
    # ¿Procesar en meses?
    # ------------------------------------------------------------------
    procesar_en_meses = bool(edades_meses)
    if not procesar_en_meses and edades_anios:
        if max(edades_anios) < 5 and actividad_en_rangos:
            procesar_en_meses = True

    # ------------------------------------------------------------------
    # 1) RAMA MESES
    # ------------------------------------------------------------------
    fechas_por_rango: list[date] = []
    if procesar_en_meses:
        todas_edades_meses = sorted(
            set(edades_meses + [an * 12 for an in edades_anios])
        )
        if not todas_edades_meses:
            return [
                {
                    "fecha_tope": None,
                    "razon_no_agendado": "No hay edades válidas después de procesar",
                    "actividad_num": None,
                }
            ]

        def siguiente_edad_meses(m: int) -> int:
            """Regla especial 36→48, 48→60, 60→72"""
            if m == 36:
                return 48
            if m == 48:
                return 60
            if m == 60:
                return 72
            return m + 1

        #
        # a) Con rangos
        #
        if actividad_en_rangos:
            for r_min, r_max in rangos:
                edades_en_rango = [
                    e for e in todas_edades_meses if r_min <= e <= r_max
                ]
                if not edades_en_rango:
                    continue

                max_edad = max(edades_en_rango)
                edad_obj = siguiente_edad_meses(max_edad)
                fecha_tope_rango = _sumar_meses(FECHA_NACIMIENTO, edad_obj)

                if inicio_contrato <= fecha_tope_rango <= fin_contrato:
                    fechas_por_rango.append(fecha_tope_rango)

            # Si no cayó ninguno en ventana contrato → estrategia fallback
            if not fechas_por_rango:
                meses_inicio = (
                    relativedelta(inicio_contrato, FECHA_NACIMIENTO).years * 12
                    + relativedelta(inicio_contrato, FECHA_NACIMIENTO).months
                )
                edad_obj = max(siguiente_edad_meses(max(todas_edades_meses)), meses_inicio)
                while edad_obj <= 72:  # bucle de búsqueda
                    fecha_obj = _sumar_meses(FECHA_NACIMIENTO, edad_obj)
                    if inicio_contrato <= fecha_obj <= fin_contrato:
                        fechas_por_rango.append(fecha_obj)
                        break
                    edad_obj += 1

                if not fechas_por_rango:  # último fallback
                    fechas_por_rango.append(
                        min(
                            fin_contrato,
                            max(
                                inicio_contrato,
                                _sumar_meses(
                                    FECHA_NACIMIENTO,
                                    siguiente_edad_meses(max(todas_edades_meses)),
                                ),
                            ),
                        )
                    )
        #
        # b) Sin rangos
        #
        else:
            max_edad = max(todas_edades_meses)
            edad_obj = siguiente_edad_meses(max_edad)
            fecha_tope = _sumar_meses(FECHA_NACIMIENTO, edad_obj)
            if not (inicio_contrato <= fecha_tope <= fin_contrato):
                meses_inicio = (
                    relativedelta(inicio_contrato, FECHA_NACIMIENTO).years * 12
                    + relativedelta(inicio_contrato, FECHA_NACIMIENTO).months
                )
                edad_obj = max(edad_obj, meses_inicio)
                fecha_tope = _sumar_meses(FECHA_NACIMIENTO, edad_obj)
                if not inicio_contrato <= fecha_tope <= fin_contrato:
                    fecha_tope = min(
                        fin_contrato,
                        max(
                            inicio_contrato,
                            _sumar_meses(
                                FECHA_NACIMIENTO,
                                siguiente_edad_meses(max(todas_edades_meses)),
                            ),
                        ),
                    )
            fechas_por_rango.append(fecha_tope)

    # ------------------------------------------------------------------
    # 2) RAMA AÑOS
    # ------------------------------------------------------------------
    elif edades_anios:
        max_edad = max(edades_anios)
        fecha_tope_max = _sumar_anios(FECHA_NACIMIENTO, max_edad + 1)
        fecha_obj = min(fin_contrato, max(inicio_contrato, fecha_tope_max))
        fechas_por_rango.append(fecha_obj)
    else:
        return [
            {
                "fecha_tope": None,
                "razon_no_agendado": "No hay edades válidas para procesar",
                "actividad_num": None,
            }
        ]

    # ------------------------------------------------------------------
    # 3) Expandir por actividad
    # ------------------------------------------------------------------
    if num_actividades <= 0:
        return [
            {
                "fecha_tope": None,
                "razon_no_agendado": "No hay actividades a generar",
                "actividad_num": None,
            }
        ]

    for i in range(1, num_actividades + 1):
        idx = min(i, len(fechas_por_rango)) - 1  # -1 porque lista 0‑index
        fecha_tope_i = fechas_por_rango[idx]

        resultados.append(
            {
                "fecha_tope": fecha_tope_i,
                "razon_no_agendado": None,
                "actividad_num": i,
            }
        )

    return resultados


def calcular_fecha_atencion(
    fecha_tope: date | None,
    FECHA_NACIMIENTO: date,
    EDAD_QUE_TUVO: str,
    REGIONAL: str,
    actividad_num: int,
    sub_actividad_num: int,
    frecuencia_meses: int,
    NOMBRE_TECNOLOGIA: str,
) -> date | None:
    if (
        fecha_tope is None
        or FECHA_NACIMIENTO is None
        or EDAD_QUE_TUVO is None
        or REGIONAL is None
        or NOMBRE_TECNOLOGIA is None
    ):
        return None

    inicio_contrato = contratos[REGIONAL]["inicio"]
    fin_contrato = contratos[REGIONAL]["fin"]

    edades_meses, edades_anios = _parse_edades(EDAD_QUE_TUVO)
    if not (edades_meses or edades_anios):
        return None

    procesar_en_meses = bool(edades_meses) or (
        edades_anios and max(edades_anios) < 5
    )

    if procesar_en_meses:
        todas = sorted(set(edades_meses + [a * 12 for a in edades_anios]))
        rangos = rangos_actividades.get(NOMBRE_TECNOLOGIA, [])
        edad_base = None

        for r_min, r_max in rangos:
            en_rango = [e for e in todas if r_min <= e <= r_max]
            if not en_rango:
                continue

            fechas_posibles = [
                _sumar_meses(FECHA_NACIMIENTO, e + 1) for e in en_rango
            ]
            if fecha_tope in fechas_posibles:
                edad_base = min(en_rango)
                break

        if edad_base is None:
            edad_base = min(todas)

        fecha_base = FECHA_NACIMIENTO + relativedelta(months=edad_base)
    else:
        edad_base = min(edades_anios)
        fecha_base = FECHA_NACIMIENTO + relativedelta(years=edad_base)

    # Ajuste a contrato
    if fecha_base < inicio_contrato:
        fecha_base = inicio_contrato
    elif fecha_base > fin_contrato:
        fecha_base = fin_contrato

    # Frecuencia cada 6m
    if frecuencia_meses == 6:
        if sub_actividad_num == 1:
            fecha_atencion = fecha_base
        elif sub_actividad_num == 2:
            fecha_atencion = fecha_base + relativedelta(months=6)
    else:
        fecha_atencion = fecha_base

    if fecha_atencion: # type: ignore
        fecha_atencion = min(fecha_atencion, fecha_tope, fin_contrato)
        if not (inicio_contrato <= fecha_atencion <= fin_contrato):
            return None
    return fecha_atencion # type: ignore

OVERRIDE_TECH = {
    # → deben ser anuales, una sola actividad
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA": (12, 1),
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA": (12, 1),

    # → debe ser semestral, dos actividades
    "SUMINISTRO DE PRESERVATIVOS": (6, 2),
    "SUMINISTRO DE ANTICONCEPTIVO ORAL O INYECTABLE":(6,2)
}

RANGO_OVERRIDE = {
    # valor final deseado
    "SUMINISTRO DE PRESERVATIVOS": "29-110",
    "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA":"3-110",
    "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA":"3-110",
    "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA":"18-110"
}

def _std_rango_edad(nombre: str, rango_actual: str):
    rangos = rangos_actividades.get(nombre)
    if not rangos:                 # si no hay info, devuelvo el original
        return rango_actual
    mn = min(r[0] for r in rangos)
    mx = max(r[1] for r in rangos)
    return f"{mn}-{mx}"

def _corr_freq(row):
    tech = row["NOMBRE_TECNOLOGIA"]
    if tech in OVERRIDE_TECH:
        return OVERRIDE_TECH[tech][0]      # frecuencia
    return row["frecuencia_meses"]

def _corr_numact(row):
    tech = row["NOMBRE_TECNOLOGIA"]
    if tech in OVERRIDE_TECH:
        return OVERRIDE_TECH[tech][1]      # num_actividades
    return row["num_actividades"]


def fecha_tope(bas_historica) -> pl.DataFrame:

 # 1) Añadir inicio/fin de contrato
    
    BAS_HISTORICA = pl.read_parquet(OUT / "bas_historica.parquet")


    BAS_HISTORICA = (
        BAS_HISTORICA
        .with_columns(
            frecuencia_meses = pl.struct(["NOMBRE_TECNOLOGIA", "frecuencia_meses"])
                .map_elements(_corr_freq, return_dtype=pl.Int16),
            num_actividades  = pl.struct(["NOMBRE_TECNOLOGIA", "num_actividades"])
                .map_elements(_corr_numact, return_dtype=pl.Int16),
        )
    )

    BAS_HISTORICA = BAS_HISTORICA.with_columns(
    RANGO_EDAD = (
        pl.struct(["NOMBRE_TECNOLOGIA", "RANGO_EDAD"])
        .map_elements(
            lambda row: (
                RANGO_OVERRIDE.get(row["NOMBRE_TECNOLOGIA"])
                or _std_rango_edad(row["NOMBRE_TECNOLOGIA"], row["RANGO_EDAD"])
            )
        )
    )
    )

    BAS_HISTORICA = (
        BAS_HISTORICA.with_columns(
            inicio_contrato=pl.col("REGIONAL").map_elements(
                lambda r: contratos[r]["inicio"], return_dtype=pl.Date
            ),
            fin_contrato=pl.col("REGIONAL").map_elements(
                lambda r: contratos[r]["fin"], return_dtype=pl.Date
            ),
        )
        # 2) AJUSTAR num_actividades ANTES de calcular fecha_tope
        .with_columns(
            num_actividades_ajustado=pl.when(pl.col("frecuencia_meses") == 6)
            .then(2)  # Para frecuencia_meses = 6, siempre 2 actividades
            .otherwise(pl.col("num_actividades"))
        )
        # 3) calcular FECHA_TOPE_RESULTADOS con el número ajustado
        .with_columns(
            FECHA_TOPE_RESULTADOS=pl.struct(
                [
                    "FECHA_NACIMIENTO",
                    "EDAD",
                    "EDAD_QUE_TUVO",
                    "num_actividades_ajustado",  # ← Usar el ajustado
                    "NOMBRE_TECNOLOGIA",
                    "DOCUMENTO",
                    "inicio_contrato",
                    "fin_contrato",
                ]
            ).map_elements(
                lambda row: calcular_fecha_tope(
                    FECHA_NACIMIENTO=row["FECHA_NACIMIENTO"],
                    EDAD=row["EDAD"],
                    EDAD_QUE_TUVO=row["EDAD_QUE_TUVO"],
                    num_actividades=row["num_actividades_ajustado"],  # ← Usar el ajustado
                    NOMBRE_TECNOLOGIA=row["NOMBRE_TECNOLOGIA"],
                    DOCUMENTO=row["DOCUMENTO"],
                    inicio_contrato=row["inicio_contrato"],
                    fin_contrato=row["fin_contrato"],
                ),
                return_dtype=pl.List(
                    pl.Struct(
                        {
                            "fecha_tope": pl.Date,
                            "razon_no_agendado": pl.Utf8,
                            "actividad_num": pl.Int16,
                        }
                    )
                ),
            )
        )
        # 4) Explode (equiv. unnest)
        .explode("FECHA_TOPE_RESULTADOS")
        .with_columns(
            pl.col("FECHA_TOPE_RESULTADOS").struct.field("fecha_tope").alias("fecha_tope"),
            pl.col("FECHA_TOPE_RESULTADOS")
            .struct.field("razon_no_agendado")
            .alias("razon_no_agendado"),
            pl.col("FECHA_TOPE_RESULTADOS")
            .struct.field("actividad_num")
            .alias("actividad_num"),
        )
        .drop("FECHA_TOPE_RESULTADOS")
        # 5) Asignar sub_actividad_num basado en frecuencia_meses y actividad_num
        .with_columns(
            sub_actividad_num=pl.when(pl.col("frecuencia_meses") == 6)
            .then(pl.col("actividad_num"))  # Para freq=6: sub_actividad_num = actividad_num
            .otherwise(1)  # Para freq≠6: siempre sub_actividad_num = 1
        )
        # 6) Ajustar actividad_num para frecuencia_meses = 6
        .with_columns(
            actividad_num=pl.when(pl.col("frecuencia_meses") == 6)
            .then(1)  # Para freq=6: siempre actividad_num = 1
            .otherwise(pl.col("actividad_num"))  # Para freq≠6: mantener actividad_num original
        )
        # 7) FECHA_DE_ATENCION
        .with_columns(
            FECHA_DE_ATENCION=pl.struct(
                [
                    "fecha_tope",
                    "FECHA_NACIMIENTO",
                    "EDAD_QUE_TUVO",
                    "REGIONAL",
                    "actividad_num",
                    "sub_actividad_num",
                    "frecuencia_meses",
                    "NOMBRE_TECNOLOGIA",
                ]
            ).map_elements(
                lambda row: calcular_fecha_atencion(**row),
                return_dtype=pl.Date,
            )
        )
        .drop(["inicio_contrato", "fin_contrato", "num_actividades_ajustado"])
    )

    BAS_HISTORICA.write_parquet(OUT / "bas_historica_fechatope.parquet")

    return BAS_HISTORICA

def codigo_diario_tablero_pym(BAS_HISTORICA) -> pl.DataFrame:
    # 1) lista distinta de tecnologías
    nombres_distintos = (
        BAS_HISTORICA
        .select("NOMBRE_TECNOLOGIA")  
        .unique()                     
    )

    # 2) conteo y orden
    nombres = (
        BAS_HISTORICA
        .group_by("NOMBRE_TECNOLOGIA")
        .agg(pl.count().alias("frecuencia"))
        .sort("frecuencia", descending=True)
        .sort("NOMBRE_TECNOLOGIA")       
    )

    return nombres

#BASE ESTADO CITA - CORREGUIR NOMBRE DE EXAMEN - UNION BASES FINALES
def build_pym_general(BASE_HISTORICA) -> pl.DataFrame:
    carpeta_sucre = BASE / "ACTIVIDADES_PYM" / "ACTIVIDADES_PYM_SUCRE"

    archivos_sucre = sorted(carpeta_sucre.glob("*.xlsx"))

    planilla_citas_sucre = pl.concat(
        [read_plantillas_citas(f) for f in archivos_sucre],
        how="vertical",
        rechunk=True,
    )

    
    carpeta_cerete = BASE / "ACTIVIDADES_PYM" / "ACTIVIDADES_PYM_CERETE"

    archivos_cerete = sorted(carpeta_cerete.glob("*.xlsx"))

    planilla_citas_cerete = pl.concat(
        [read_plantillas_citas(f) for f in archivos_cerete],
        how="vertical",
        rechunk=True,
    )    

    PLANES_VALIDOS = [
    "GRUPO ETARIO",
    "MATERNO PERINATAL",
    "ATENCION PRECONCEPCIONAL",
    "SER MADRE HIJO",
    ]

    planilla_citas_sucre = planilla_citas_sucre.filter(
            pl.col("Atendido").is_not_null() &
            pl.col("Plan").is_in(PLANES_VALIDOS)
        )
    planilla_citas_cerete = planilla_citas_cerete.filter(
        pl.col("Atendido").is_not_null() &
        pl.col("Plan").is_in(PLANES_VALIDOS)
    )
   

    planilla_citas_sucre = planilla_citas_sucre.with_columns(
        pl.col("Examen")
        .replace(MAP_EXAMENES, default=pl.col("Examen"))   # mantiene el valor si no está en el dict
        .fill_null("DESCONOCIDO")                          # NA → “DESCONOCIDO”
        .alias("Examen")
    )
    planilla_citas_cerete = planilla_citas_cerete.with_columns(
        pl.col("Examen")
        .replace(MAP_EXAMENES, default=pl.col("Examen"))   # mantiene el valor si no está en el dict
        .fill_null("DESCONOCIDO")                          # NA → “DESCONOCIDO”
        .alias("Examen")
    )

    cols_finales = {
    "Documento":      "DOCUMENTO",
    "Atendido":       "FECHA_ATENCION",
    "Profesional":    "PROFESIONAL",
    "Tipo Cita":      "TIPO_CITA",
    "Examen":         "NOMBRE_TECNOLOGIA",
    "Plan":           "PLAN",
    "Sede":           "SEDE",
    "Mes":            "MES",
    }

    planilla_citas_sucre=planilla_citas_sucre.select([pl.col(orig).alias(nuevo) for orig, nuevo in cols_finales.items()])    
    planilla_citas_cerete=planilla_citas_cerete.select([pl.col(orig).alias(nuevo) for orig, nuevo in cols_finales.items()])    

    BASE_HISTORICA = BASE_HISTORICA.with_columns(
        pl.col("DOCUMENTO").cast(pl.Float64)
    )

    planilla_citas_cerete = planilla_citas_cerete.with_columns(pl.col("DOCUMENTO").cast(pl.Float64))
    planilla_citas_sucre = planilla_citas_sucre.with_columns(pl.col("DOCUMENTO").cast(pl.Float64))

    planilla_citas_cerete = planilla_citas_cerete.with_columns(pl.col("FECHA_ATENCION")
                                                               .map_elements(_parse_fecha,return_dtype=pl.Date))
    planilla_citas_sucre = planilla_citas_sucre.with_columns(pl.col("FECHA_ATENCION")
                                                               .map_elements(_parse_fecha,return_dtype=pl.Date))
   
    planilla_citas = pl.concat(
        [planilla_citas_sucre, planilla_citas_cerete],
        how="vertical",
        rechunk=True,
    )
    planilla_citas_seq = (
        planilla_citas
        .filter(pl.col("NOMBRE_TECNOLOGIA").is_in(BASE_HISTORICA["NOMBRE_TECNOLOGIA"]))
        .sort(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "FECHA_ATENCION"])
        .with_columns(
            (pl.cum_count("DOCUMENTO").over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1)
            .alias("activity_seq")
        )
        .select(
            "DOCUMENTO", "NOMBRE_TECNOLOGIA", "activity_seq",
            "FECHA_ATENCION", "PROFESIONAL", "TIPO_CITA", "PLAN", "MES"
        )
    )

    BASE_HISTORICA_seq = (
        BASE_HISTORICA
        .sort(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "fecha_tope"])  # asegurar orden lógico
        .with_columns(
            (pl.cum_count("DOCUMENTO").over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1)
            .alias("activity_seq")
        )
    )

    BASE_PYM_GENERAL = (
        BASE_HISTORICA_seq
        .join(
            planilla_citas_seq,
            on=["DOCUMENTO", "NOMBRE_TECNOLOGIA", "activity_seq"],
            how="left",
        )
        .with_columns(
            pl.when(pl.col("FECHA_ATENCION").is_null())
            .then(pl.lit("No"))
            .otherwise(pl.lit("Sí"))
            .alias("SE_REALIZO")
        )
        .drop("activity_seq")
    )    

    extra_activities = (
        planilla_citas_seq
        .join(
            BASE_HISTORICA.select(cols_base).unique(
                subset=["DOCUMENTO", "NOMBRE_TECNOLOGIA"]
            ),
            on=["DOCUMENTO", "NOMBRE_TECNOLOGIA"],
            how="left",
        )
        .join(
            BASE_HISTORICA_seq.select(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "activity_seq"]),
            on=["DOCUMENTO", "NOMBRE_TECNOLOGIA", "activity_seq"],
            how="anti",      # ≈ anti_join
        )
        .filter(pl.col("REGIONAL").is_not_null())  # sólo si hubo match en BASE_HISTORICA
        .with_columns(pl.lit("Sí").alias("SE_REALIZO"))
        .drop("activity_seq")
    )
    extra_activities = extra_activities.select(BASE_PYM_GENERAL.columns)

    # Combinar
    BASE_PYM_GENERAL = pl.concat(
        [BASE_PYM_GENERAL, extra_activities],
        how="vertical",
        rechunk=True,
    )    
    """
    print(
    BASE_PYM_GENERAL
        .group_by("SE_REALIZO")
        .agg(pl.count().alias("filas"))
        )
    """
    BASE_PYM_GENERAL.write_parquet(OUT/"BASE_PYM_GENERAL.parquet")
    return BASE_PYM_GENERAL

#UNIR BASES DE LABORATORIOS
def laboratorios (BASE_HISTORICA,BASE_PYM_GENERAL) -> pl.DataFrame:
    p24 = BASE / "LABORATORIOS_PYM"/"laboratorios_consolidado_2024.parquet"
    p25 = BASE / "LABORATORIOS_PYM"/"laboratorios_consolidado_2025.parquet"

    LABORATORIOS = pl.concat(
        [pl.read_parquet(p24), pl.read_parquet(p25)],
        how="vertical",
        rechunk=True,
    )
    LABORATORIOS = LABORATORIOS.with_columns(
    pl.col("fechaOrden").map_elements(_parse_ddmmyyyy, return_dtype=pl.Date)
    )   
    LABORATORIOS = (
        LABORATORIOS
        .with_columns(
            pl.col("nombreexamen")
            .replace(MAP_LABS, default=pl.col("nombreexamen"))
            .alias("nombreexamen")
        )
        .drop_nulls("nombreexamen")
    )
    LABORATORIOS = (
        LABORATORIOS
        .with_columns(
            pl.col("fechaOrden")
            .dt.strftime("%B %Y")
            .alias("MES")
        )
        .select(
            DOCUMENTO = (
                pl.col("historia")
                .str.replace_all(r"[^0-9]", "")        # elimina todo salvo dígitos
                .replace("", None)
                .str.strip_chars()                           # quita espacios residuales
                .cast(pl.Float64, strict=False)                      # finalmente numérico
            ),
            FECHA_ATENCION = pl.col("fechaOrden"),
            PROFESIONAL    = pl.col("medicoMedsinu"),
            TIPO_CITA      = pl.col("tipo"),
            NOMBRE_TECNOLOGIA = pl.col("nombreexamen"),
            MES = pl.col("MES")
        )
        .drop_nulls("DOCUMENTO")
    )
    LABORATORIOS_seq = (
        LABORATORIOS
        .with_columns(pl.col("DOCUMENTO").cast(pl.Utf8, strict=False))
        .filter(pl.col("NOMBRE_TECNOLOGIA").is_in(BASE_HISTORICA["NOMBRE_TECNOLOGIA"]))
        .sort(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "FECHA_ATENCION"])
        
        .with_columns(
            (pl.cum_count("DOCUMENTO").over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1)
            .alias("activity_seq")
        )
        .unique(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "FECHA_ATENCION"])  # elimina duplicados exactos
        
    )


    BASE_PYM_GENERAL_seq = (
        BASE_PYM_GENERAL
        .with_columns(pl.col("DOCUMENTO").cast(pl.Utf8, strict=False))
        .filter(pl.col("SE_REALIZO") == "No")
        .sort(["DOCUMENTO", "NOMBRE_TECNOLOGIA"])
        .with_columns(
            (pl.cum_count("DOCUMENTO").over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1)
            .alias("activity_seq")
        )
    )

    BASE_PYM_UPDATED = (
        BASE_PYM_GENERAL_seq
        .join(
            LABORATORIOS_seq,
            on=["DOCUMENTO", "NOMBRE_TECNOLOGIA", "activity_seq"],
            how="left",
            suffix="_lab",
        )
        .with_columns(pl.col("DOCUMENTO").cast(pl.Utf8, strict=False))
        .with_columns(
            pl.when(pl.col("FECHA_ATENCION_lab").is_not_null())
            .then(pl.lit("Sí")).otherwise(pl.col("SE_REALIZO"))
            .alias("SE_REALIZO"),
            pl.col("FECHA_ATENCION_lab").fill_null(pl.col("FECHA_ATENCION")).alias("FECHA_ATENCION"),
            pl.col("PROFESIONAL_lab").fill_null(pl.col("PROFESIONAL")).alias("PROFESIONAL"),
            pl.col("TIPO_CITA_lab").fill_null(pl.col("TIPO_CITA")).alias("TIPO_CITA"),
            pl.col("MES_lab").fill_null(pl.col("MES")).alias("MES"),
        )
        .drop("FECHA_ATENCION_lab", "PROFESIONAL_lab", "TIPO_CITA_lab", "MES_lab", "activity_seq")
    )

    BASE_PYM_YES = BASE_PYM_GENERAL.filter(pl.col("SE_REALIZO") == "Sí")    


    extra_activities = (
        LABORATORIOS_seq
        .join(
            BASE_PYM_GENERAL_seq.select(["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"]),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"],
            how="anti",        # aún sin match
        )
        .join(
            BASE_PYM_UPDATED.filter(pl.col("SE_REALIZO") == "Sí")
                            .select("DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"],
            how="anti",        # descarta ya emparejados
        )
        .join(
            BASE_HISTORICA.select(cols_base).unique(
                subset=["DOCUMENTO","NOMBRE_TECNOLOGIA"]
            ),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA"],
            how="left",
        )
        .filter(pl.col("REGIONAL").is_not_null())
        .with_columns(pl.lit("Sí").alias("SE_REALIZO"))
        .drop("activity_seq")
        .cast(pl.Float64, strict=False)
    )
    #extra_activities = extra_activities.select(BASE_PYM_GENERAL.columns)

    expected_types = dict(zip(
        BASE_PYM_YES.columns,          # ambas tablas tienen el mismo orden
        BASE_PYM_YES.dtypes 
    ))

    extra_activities = (
    extra_activities
    # añade cualquier columna faltante con nulls
    .with_columns(
        *[
            pl.lit(None).cast(dtype).alias(col)
            for col, dtype in expected_types.items()
            if col not in extra_activities.columns
        ]
    )
    # castea las existentes al dtype correcto
    .with_columns(
        *[
            pl.col(col).cast(expected_types[col], strict=False)
            for col in extra_activities.columns
            if col in expected_types
        ]
    )
    # re‑ordena las columnas para que coincidan
    .select(list(expected_types.keys()))
    )
    
    BASE_PYM_UPDATED = BASE_PYM_UPDATED.with_columns(
        pl.col("DOCUMENTO").cast(pl.Float64, strict=False)
    )

    BASE_PYM_GENERAL = pl.concat(
        [BASE_PYM_YES, BASE_PYM_UPDATED, extra_activities],
        how="vertical",
        rechunk=True,
    )

    # limpiar celular
    BASE_PYM_GENERAL = BASE_PYM_GENERAL.with_columns(
        pl.col("CELULAR").str.replace_all(r"[^0-9]", "")
    )

    # verificación final
    """
    print(
        BASE_PYM_GENERAL
        .group_by("SE_REALIZO")
        .agg(pl.count().alias("filas"))
    )
    """


    return BASE_PYM_GENERAL

def fix_data_types(df):
    return df.with_columns([
        # Columnas que deben ser String
        pl.col("REGIONAL").cast(pl.Utf8, strict=False),
        pl.col("NOMBRE_TECNOLOGIA").cast(pl.Utf8, strict=False),
        pl.col("RANGO_EDAD").cast(pl.Utf8, strict=False),
        pl.col("EDAD_QUE_TUVO").cast(pl.Utf8, strict=False),
        pl.col("SEXO").cast(pl.Utf8, strict=False),
        pl.col("TIPO_DOCUMENTO").cast(pl.Utf8, strict=False),
        pl.col("PRIMER_APELLIDO").cast(pl.Utf8, strict=False),
        pl.col("SEGUNDO_APELLIDO").cast(pl.Utf8, strict=False),
        pl.col("PRIMER_NOMBRE").cast(pl.Utf8, strict=False),
        pl.col("SEGUNDO_NOMBRE").cast(pl.Utf8, strict=False),
        pl.col("EDAD").cast(pl.Utf8, strict=False),
        pl.col("EDAD_AMD").cast(pl.Utf8, strict=False),
        pl.col("CURSO_VIDA").cast(pl.Utf8, strict=False),
        pl.col("ZONA").cast(pl.Utf8, strict=False),
        pl.col("REGIMEN").cast(pl.Utf8, strict=False),
        pl.col("DIRECCION").cast(pl.Utf8, strict=False),
        pl.col("TELEFONO").cast(pl.Utf8, strict=False),
        pl.col("CELULAR").cast(pl.Utf8, strict=False),
        pl.col("CORREO").cast(pl.Utf8, strict=False),
        pl.col("NOVEDAD").cast(pl.Utf8, strict=False),
        pl.col("CUPS").cast(pl.Utf8, strict=False),
        pl.col("motivo_cero").cast(pl.Utf8, strict=False),
        pl.col("razon_no_agendado").cast(pl.Utf8, strict=False),
        pl.col("PROFESIONAL").cast(pl.Utf8, strict=False),
        pl.col("TIPO_CITA").cast(pl.Utf8, strict=False),
        pl.col("PLAN").cast(pl.Utf8, strict=False),
        pl.col("MES").cast(pl.Utf8, strict=False),
        pl.col("SE_REALIZO").cast(pl.Utf8, strict=False),
        
        # Columnas que deben ser Date
        pl.col("FECHA_NACIMIENTO").cast(pl.Date, strict=False),
        pl.col("FECHA_INGRESO").cast(pl.Date, strict=False),
        pl.col("FECHA_FIN").cast(pl.Date, strict=False),
        pl.col("fecha_tope").cast(pl.Date, strict=False),
        pl.col("FECHA_DE_ATENCION").cast(pl.Date, strict=False),
        pl.col("FECHA_ATENCION").cast(pl.Date, strict=False),
        
        # Columnas que deben ser Int
        pl.col("frecuencia_meses").cast(pl.Int16, strict=False),
        pl.col("num_actividades").cast(pl.Int16, strict=False),
        pl.col("actividad_num").cast(pl.Int16, strict=False),
        pl.col("sub_actividad_num").cast(pl.Int16, strict=False),
        pl.col("activity_seq").cast(pl.Int64, strict=False),
        
        # DOCUMENTO mantener como Float64
        pl.col("DOCUMENTO").cast(pl.Float64, strict=False),
    ])

def build_base_medicamentos() -> pl.DataFrame:
    carpeta_cerete = BASE / "MEDICAMENTOS_PYM" / "CERETE"
    carpeta_sucre  = BASE / "MEDICAMENTOS_PYM" / "SUCRE"

    base_cerete = _leer_archivos_medicamentos(carpeta_cerete, "CERETE")
    base_sucre  = _leer_archivos_medicamentos(carpeta_sucre,  "SUCRE")

    BASE_MEDICAMENTOS = pl.concat(
        [base_cerete, base_sucre],
        how="vertical",
        rechunk=True,
    )

    if BASE_MEDICAMENTOS.is_empty():
        print("[WARN] BASE_MEDICAMENTOS quedó vacía")
        return BASE_MEDICAMENTOS

    # Normalizar la columna de fecha
    BASE_MEDICAMENTOS = BASE_MEDICAMENTOS.with_columns(
        pl.col("Fecha ingreso")
          .map_elements(_parse_fecha, return_dtype=pl.Date)
          .alias("Fecha ingreso"),

        # FECHA_ENTREGA = coalesce(`Fecha ingreso`)  →  si existiese otra fecha, la añades en el .coalesce
        pl.col("Fecha ingreso").alias("FECHA_ENTREGA"),
    )

    return BASE_MEDICAMENTOS


def fortificacion (BASE_MEDICAMENTOS,BASE_HISTORICA,BASE_PYM_GENERAL) -> pl.DataFrame:
     
    # Paso 1: Filtrar
    base_filtered = BASE_MEDICAMENTOS.filter(
        pl.col("Cod Producto").is_not_null()
        & (
            pl.col("Cod Producto").str.to_uppercase().str.contains("VITAMIX")
            | pl.col("Cod Producto").str.to_uppercase().str.contains("A11AA01")
        )
    )
    base_filtered.write_parquet(OUT / "base_filtered.parquet")     
    # Paso 2: Agregar columnas
    base_with_columns = (
        base_filtered

        # 1️⃣  Asegúrate de que FECHA_ENTREGA sea Date
        .with_columns(
            pl.col("FECHA_ENTREGA")
            .str.strptime(pl.Date, "%Y-%m-%d", strict=False) 
        )

        # 2️⃣  Añade las columnas nuevas
            .with_columns(
                pl.lit("FORTIFICACIÓN CASERA CON MICRONUTRIENTES").alias("NOMBRE_TECNOLOGIA"),
                pl.col("Documento").cast(pl.Utf8, strict=False).str.strip_chars().alias("DOCUMENTO"),
                pl.col("FECHA_ENTREGA").alias("FECHA_ATENCION"),
                pl.col("Profesional").cast(pl.Utf8, strict=False).alias("PROFESIONAL"),
                pl.lit("ENTREGA MEDICAMENTO").alias("TIPO_CITA"),
                pl.col("FECHA_ENTREGA").dt.strftime("%B %Y").str.to_uppercase().alias("MES"),
            )
        )
    
    # Paso 3: Seleccionar y limpiar
    BASE_FORTIFICACION = (
        base_with_columns
        .select([
            "DOCUMENTO","FECHA_ATENCION","PROFESIONAL","TIPO_CITA",
            "NOMBRE_TECNOLOGIA","MES","REGIONAL"
        ])
        .drop_nulls(["DOCUMENTO"])
        
    )

    tecnologias = (
    BASE_HISTORICA
    .select("NOMBRE_TECNOLOGIA")
    .to_series()
    .unique()
    .to_list()            
    )

    FORTIFICACION_seq = (
        BASE_FORTIFICACION
        .with_columns(
            pl.col("NOMBRE_TECNOLOGIA").cast(pl.String) 
        )
        .filter(pl.col("NOMBRE_TECNOLOGIA").is_in(tecnologias))
        .sort(["DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"])
        .with_columns(
            (pl.cum_count("DOCUMENTO")
            .over(["DOCUMENTO","NOMBRE_TECNOLOGIA"]) + 1
            ).alias("activity_seq")
        )
    )

    FORTIFICACION_seq = FORTIFICACION_seq.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))

    BASE_PYM_GENERAL_seq = (
        BASE_PYM_GENERAL
        .filter(pl.col("SE_REALIZO") == "No")
        .sort(["DOCUMENTO","NOMBRE_TECNOLOGIA"])
        .with_columns(
            (pl.cum_count("DOCUMENTO")
            .over(["DOCUMENTO","NOMBRE_TECNOLOGIA"]) + 1
            ).alias("activity_seq")
        )
    )  
    BASE_PYM_GENERAL_seq = BASE_PYM_GENERAL_seq.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))

    BASE_PYM_UPDATED = (
    BASE_PYM_GENERAL_seq
    .join(
        FORTIFICACION_seq,
        on=["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"],
        how="left",
        suffix="_fort",
    )
    .with_columns(
        pl.when(pl.col("FECHA_ATENCION_fort").is_not_null())
          .then(pl.lit("Sí")).otherwise(pl.col("SE_REALIZO"))
          .alias("SE_REALIZO"),
        pl.col("FECHA_ATENCION_fort").fill_null(pl.col("FECHA_ATENCION")).alias("FECHA_ATENCION"),
        pl.col("PROFESIONAL_fort").fill_null(pl.col("PROFESIONAL")).alias("PROFESIONAL"),
        pl.col("TIPO_CITA_fort").fill_null(pl.col("TIPO_CITA")).alias("TIPO_CITA"),
        pl.col("MES_fort").fill_null(pl.col("MES")).alias("MES"),
    )
    .drop("FECHA_ATENCION_fort","PROFESIONAL_fort","TIPO_CITA_fort","REGIONAL_fort",
          "MES_fort","activity_seq")
    )

    BASE_PYM_UPDATED = BASE_PYM_UPDATED.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    BASE_HISTORICA = BASE_HISTORICA.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    BASE_PYM_YES = BASE_PYM_GENERAL.filter(pl.col("SE_REALIZO") == "Sí")  

    cols_base = [
        "DOCUMENTO","NOMBRE_TECNOLOGIA","REGIONAL","frecuencia_meses","RANGO_EDAD",
        "EDAD_QUE_TUVO","SEXO","TIPO_DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
        "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
        "CURSO_VIDA","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR","CORREO",
        "NOVEDAD","FECHA_INGRESO","FECHA_FIN","CUPS","num_actividades","motivo_cero",
        "fecha_tope","razon_no_agendado","actividad_num","sub_actividad_num",
        "FECHA_DE_ATENCION"
    ] 

    extra_activities = (
        FORTIFICACION_seq
        .join(
            BASE_PYM_GENERAL_seq.select(["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"]),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"],
            how="anti",
        )
        .join(
            BASE_PYM_UPDATED.filter(pl.col("SE_REALIZO") == "Sí")
                            .select("DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"),
                            
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"],
            how="anti",
        )
        .join(
            BASE_HISTORICA.select(cols_base).unique(
                subset=["DOCUMENTO","NOMBRE_TECNOLOGIA"]
            ),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA"],
            how="left",
        )
        .filter(pl.col("REGIONAL").is_not_null())
        .with_columns(pl.lit("Sí").alias("SE_REALIZO"))
        .drop("activity_seq")

    )

    BASE_PYM_GENERAL = pl.concat(
        [BASE_PYM_YES, BASE_PYM_UPDATED, extra_activities],
        how="diagonal",
        rechunk=True,
    )

    BASE_PYM_GENERAL = BASE_PYM_GENERAL.with_columns(
        pl.col("CELULAR").str.replace_all(r"[^0-9]", ""),
    )

    # (opcional) asegurar tipo Date en FECHA_ATENCION
    BASE_PYM_GENERAL = BASE_PYM_GENERAL.with_columns(
        pl.col("FECHA_ATENCION").cast(pl.Date, strict=False)
    )
    """
    print(
        BASE_PYM_GENERAL.group_by("SE_REALIZO").agg(pl.count().alias("filas"))
    )
    """
    BASE_PYM_GENERAL.write_parquet(OUT / "BASE_PYM_GENERAL.parquet")

    return BASE_PYM_GENERAL

def base_preservativos (BASE_MEDICAMENTOS,BASE_HISTORICA,BASE_PYM_GENERAL) -> pl.DataFrame:

    base_filtered = (
        BASE_MEDICAMENTOS
        .filter(
            pl.col("Producto")
              .cast(pl.Utf8, strict=False)
              .str.strip_chars()
              .str.to_uppercase()
              .eq("PRESERVATIVOS")
        )
    )

    # ------------------------------------------------------------------
    # 2. Normalizar fecha y añadir columnas fijas
    # ------------------------------------------------------------------
    base_with_columns = (
        base_filtered
        .with_columns(
            _coerce_to_date(pl.col("FECHA_ENTREGA")).alias("FECHA_ENTREGA")
        )
        .with_columns(
            pl.lit("FORTIFICACIÓN CASERA CON MICRONUTRIENTES").alias("NOMBRE_TECNOLOGIA"),
            pl.col("Documento").cast(pl.Utf8, strict=False).str.strip_chars().alias("DOCUMENTO"),
            pl.col("FECHA_ENTREGA").alias("FECHA_ATENCION"),
            pl.col("Profesional").cast(pl.Utf8, strict=False).alias("PROFESIONAL"),
            pl.lit("ENTREGA MEDICAMENTO").alias("TIPO_CITA"),
            pl.col("FECHA_ENTREGA").dt.strftime("%B %Y").str.to_uppercase().alias("MES"),
        )
    )

    # ------------------------------------------------------------------
    # 3. Esquema reducido listo para secuenciar
    # ------------------------------------------------------------------
    BASE_PRESERVATIVOS = (
        base_with_columns
        .select(
            "DOCUMENTO", "FECHA_ATENCION", "PROFESIONAL", "TIPO_CITA",
            "NOMBRE_TECNOLOGIA", "MES", "REGIONAL",
        )
        .drop_nulls(["DOCUMENTO"])
    )

    # ------------------------------------------------------------------
    # 4. Numeración incremental por paciente‑tecnología
    # ------------------------------------------------------------------
    tecnologias = (
        BASE_HISTORICA.select("NOMBRE_TECNOLOGIA").to_series().unique().to_list()
    )

    PRESERVATIVOS_seq = (
        BASE_PRESERVATIVOS
        .filter(pl.col("NOMBRE_TECNOLOGIA").is_in(tecnologias))
        .sort(["DOCUMENTO", "NOMBRE_TECNOLOGIA", "FECHA_ATENCION"])
        .with_columns(
            (pl.cum_count("DOCUMENTO")        # ← pasa al menos un nombre
            .over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1
            ).alias("activity_seq")
        )
        .with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    )

    # ------------------------------------------------------------------
    # 5. Filas aún no realizadas en BASE_PYM_GENERAL
    # ------------------------------------------------------------------
    BASE_PYM_GENERAL_seq = (
        BASE_PYM_GENERAL
        .filter(pl.col("SE_REALIZO") == "No")
        .sort(["DOCUMENTO","NOMBRE_TECNOLOGIA"])
        .with_columns(
            (pl.cum_count("DOCUMENTO")        # ← pasa al menos un nombre
            .over(["DOCUMENTO", "NOMBRE_TECNOLOGIA"]) + 1
            ).alias("activity_seq")
        )
        .with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    )
    BASE_PYM_GENERAL_seq = BASE_PYM_GENERAL_seq.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    # ------------------------------------------------------------------
    # 6. Join 1‑a‑1 → BASE_PYM_UPDATED
    # ------------------------------------------------------------------
    BASE_PYM_UPDATED = (
        BASE_PYM_GENERAL_seq
        .join(
            PRESERVATIVOS_seq,
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"],
            how="left",
            suffix="_pres",
        )
        .with_columns(
            pl.when(pl.col("FECHA_ATENCION_pres").is_not_null())
              .then(pl.lit("Sí")).otherwise(pl.col("SE_REALIZO"))
              .alias("SE_REALIZO"),
            pl.col("FECHA_ATENCION_pres").fill_null(pl.col("FECHA_ATENCION")).alias("FECHA_ATENCION"),
            pl.col("PROFESIONAL_pres").fill_null(pl.col("PROFESIONAL")).alias("PROFESIONAL"),
            pl.col("TIPO_CITA_pres").fill_null(pl.col("TIPO_CITA")).alias("TIPO_CITA"),
            pl.col("MES_pres").fill_null(pl.col("MES")).alias("MES"),
        )
        .drop("FECHA_ATENCION_pres","PROFESIONAL_pres","TIPO_CITA_pres",
              "MES_pres","activity_seq")
        .with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    )

    # ------------------------------------------------------------------
    # 7. Filas ya realizadas + actividades extra
    # ------------------------------------------------------------------
    BASE_PYM_YES = BASE_PYM_GENERAL.filter(pl.col("SE_REALIZO") == "Sí")
    BASE_PYM_UPDATED = BASE_PYM_UPDATED.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))
    BASE_HISTORICA = BASE_HISTORICA.with_columns(pl.col("DOCUMENTO").cast(pl.Float64, strict=False))

    cols_base = [
        # … mismo listado que en fortificacion …
        "DOCUMENTO","NOMBRE_TECNOLOGIA","REGIONAL","frecuencia_meses","RANGO_EDAD",
        "EDAD_QUE_TUVO","SEXO","TIPO_DOCUMENTO","PRIMER_APELLIDO","SEGUNDO_APELLIDO",
        "PRIMER_NOMBRE","SEGUNDO_NOMBRE","FECHA_NACIMIENTO","EDAD","EDAD_AMD",
        "CURSO_VIDA","ZONA","REGIMEN","DIRECCION","TELEFONO","CELULAR","CORREO",
        "NOVEDAD","FECHA_INGRESO","FECHA_FIN","CUPS","num_actividades","motivo_cero",
        "fecha_tope","razon_no_agendado","actividad_num","sub_actividad_num",
        "FECHA_DE_ATENCION",
    ]

    extra_activities = (
        PRESERVATIVOS_seq
        .join(
            BASE_PYM_GENERAL_seq.select(["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"]),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","activity_seq"], how="anti",
        )
        .join(
            BASE_PYM_UPDATED.filter(pl.col("SE_REALIZO") == "Sí")
                            .select("DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA","FECHA_ATENCION"], how="anti",
        )
        .join(
            BASE_HISTORICA.select(cols_base).unique(
                subset=["DOCUMENTO","NOMBRE_TECNOLOGIA"]
            ),
            on=["DOCUMENTO","NOMBRE_TECNOLOGIA"], how="left",
        )
        .filter(pl.col("REGIONAL").is_not_null())
        .with_columns(pl.lit("Sí").alias("SE_REALIZO"))
        .drop("activity_seq")
    )

    # ------------------------------------------------------------------
    # 8. Concatenar y normalizar
    # ------------------------------------------------------------------
    BASE_PYM_GENERAL = pl.concat(
        [BASE_PYM_YES, BASE_PYM_UPDATED, extra_activities],
        how="diagonal",
        rechunk=True,
    ).with_columns(
        pl.col("CELULAR").str.replace_all(r"[^0-9]", ""),
        pl.col("FECHA_ATENCION").cast(pl.Date, strict=False),
    )
    BASE_PYM_GENERAL.write_parquet("BASE_PYM_GENERAL.parquet")
    return BASE_PYM_GENERAL