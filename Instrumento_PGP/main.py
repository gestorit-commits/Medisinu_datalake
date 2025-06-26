# citas_pgp.py – corrige pattern regex y warning de `replace`
from __future__ import annotations

from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import re

import pandas as pd
import polars as pl
from tqdm import tqdm

# ---------------------------------------------------------------------------
# 1) Rutas base
# ---------------------------------------------------------------------------
BASE = Path(
    r"C:/Users/DautmerJavierContrer/OneDrive - Inovait SAS/Medisinu/"
    r"Script R - Python - Gomedisys/Instrumentos PGP"
)

RUTAS = [
    BASE / "Planilla de citas - Gomedisys" / "Cordoba",
    BASE / "Planilla de citas - Gomedisys" / "Sucre",
    BASE / "Planilla de citas - Gomedisys",  # carpeta general
]
DESTINO = BASE / "Planilla de citas - Gomedisys" / "Reporte"

# ---------------------------------------------------------------------------
# 2) Buscar archivos
# ---------------------------------------------------------------------------

def archivos_validos(carpeta: Path):
    if not carpeta.exists():
        return []
    return [
        f for f in carpeta.glob("*")
        if not f.name.startswith("~$") and f.suffix.lower() in {".xlsx", ".csv"}
    ]

files = []
for r in RUTAS:
    files.extend(archivos_validos(r))
if not files:
    raise FileNotFoundError("No se encontraron archivos de citas.")

# ---------------------------------------------------------------------------
# 3) Catálogos
# ---------------------------------------------------------------------------
CONTRATO = {
    **dict.fromkeys([
        "SEDE PRIMARIA MONTERIA - MED", "SEDE CENTRAL DE ESPECIALISTAS -UTC",
        "SEDE PRIMARIA MONTERIA - UTC", "SEDE PLANETA RICA - UTC"], "MONTERIA"),
    **dict.fromkeys(["SEDE SINCELEJO - UTS", "SEDE SINCELEJO - UTC"], "SUCRE"),
    **dict.fromkeys(["SEDE LORICA - UTC", "SEDE CERETÉ - UTC", "SEDE CERETE - MED"], "LORICA-CERETE"),
}

# String con flag inline (?i) para case‑insensitive → Polars acepta str pero no re.Pattern
PATRON_IMAGENO = (
    r"(?i)ECOGRAF(?:IA|ÍA)|ECOGRA|RADIOGRAF|TOMOGRAF|GRAFÍA|RESONANCIA|DOPPLER|"
    r"ELASTOGRAFÍA|FLEBOGRAFÍA|ELECTROMIOGRAFÍA|OSTEODENSITOMETRÍA"
)

NORMALIZA_EXAMEN = [
    (r"MEDICINA INTERNA", "MEDICINA INTERNA"),
    (r"PSICOLOGIA|PSICOLOGÍA", "PSICOLOGIA"),
    (r"CARDIOLO", "CARDIOLOGÍA"),
    (r"DERMATOLO", "DERMATOLOGÍA"),
    (r"ELECTROCARDIOGRAMA", "ELECTROCARDIOGRAMA"),
    (r"ENDOCRINOLO", "ENDOCRINOLOGÍA"),
    (r"ENFERMER", "ENFERMERÍA"),
    (r"ESPIROMETR", "ESPIROMETRIA"),
    (r"FISIOTERAPIA", "FISIOTERAPIA"),
    (r"GASTROENTEROLOG", "GASTROENTEROLOGÍA"),
    (r"GENETICA", "GENETICA"),
    (r"GINECOLOG", "GINECOLOGÍA"),
    (r"HOLTER", "HOLTER"),
    (r"INFECTOLOG", "INFECTOLOGÍA"),
    (r"MAPA", "MAPA"),
    (r"MEDICINA GENERAL", "MEDICINA GENERAL"),
    (r"MEDICO EXPERTO", "MEDICO EXPERTO"),
    (r"PRUEBA DE ESFUERZO UNIDAD CARDIOLOGICA DEL SINU",
     "PRUEBA DE ESFUERZO UNIDAD CARDIOLOGICA DEL SINÚ"),
    (r"MESA VASCULANTE UNIDAD CARDIOLOGICA DEL SINU",
     "MESA VASCULANTE UNIDAD CARDIOLOGICA DEL SINÚ"),
    (r"NEFROLOG", "NEFROLOGÍA"),
    (r"NEUMOLOG", "NEUMOLOGÍA"),
    (r"NEUROLOG", "NEUROLOGÍA"),
    (r"NEUROPSICOLOG", "NEUROPSICOLOGÍA"),
    (r"NUTRICI", "NUTRICIÓN"),
    (r"ORTOPEDIA", "ORTOPEDIA"),
    (r"OTORRINOLARINGOLOGIA", "OTORRINOLARINGOLOGIA"),
    (r"PEDIATRIA", "PEDIATRÍA"),
    (r"PSIQUIATRIA", "PSIQUIATRÍA"),
    (r"QUIMICO FARMACEUTA", "QUIMICO FARMACEUTA"),
    (r"TERAPIA OCUPACIONAL", "TERAPIA OCUPACIONAL"),
    (r"TRABAJO SOCIAL", "TRABAJO SOCIAL"),
]

CODIGOS_PROC = {"860101 BIOPSIA DE PIEL CON SACABOCADO Y SUTURA SIMPLE",
                "860201-PRUEBA INTRADÉRMICA DE ALERGIA",
                "860202 PRUEBA EPICUTÁNEA DE ALERGIA (PRUEBA DE PARCHE)",
                "860203-PRUEBA INTRAEPIDÉRMICA DE ALERGIA CON ESCARIFICACIÓN O PUNTURA (AEROALERGENOS ALIMENTOS VENENOS DE INSECTOS O MEDICAMENTOS)",
                "861401 INFILTRACIÓN INTRALESIONAL CON MEDICAMENTO HASTA DE CINCO LESIONES",
                "861403 INFILTRACIÓN INTRALESIONAL CON MEDICAMENTO DE MÁS DE DIEZ LESIONES",                                                         
                "863101 RESECCIÓN DE LESIONES CUTÁNEAS POR CAUTERIZACIÓN, FULGURACIÓN O CRIOTERAPIA EN ÁREA GENERAL, HASTA SEIS LESIONES",           
                "863104 RESECCIÓN DE LESIONES CUTÁNEAS POR CAUTERIZACIÓN, FULGURACIÓN O CRIOTERAPIA EN ÁREA ESPECIAL, ENTRE TRES A DIEZ LESIONES",   
                "864202-RESECCIÓN DE TUMOR BENIGNO O MALIGNO DE PIEL O TEJIDO CELULAR SUBCUTÁNEO DE ÁREA ESPECIAL, ENTRE UNO A DOS CENTÍMETROS",     
                "864205 RESECCIÓN DE TUMOR BENIGNO O MALIGNO DE PIEL O TEJIDO CELULAR SUBCUTÁNEO DE ÁREA ESPECIAL, DE MÁS DE CINCO CENTÍMETROS",     
                "881112 ECOGRAFÍA CEREBRAL TRANSFONTANELAR CON TRANSDUCTOR DE 7.MHZ O MÁS",                                                          
                "881118 ECOGRAFÍA CEREBRALtra",                                                                                                      
                "881131 ECOGRAFÍA DE GLÁNDULAS SALIVALES CON TRANSDUCTOR DE 7 MHZ O MAS",                                                            
                "881132 ECOGRAFIA DE CUELLO",                                                                                                        
                "881132 ECOGRAFÍA DE CUELLO",                                                                                                        
                "881141 ECOGRAFÍA DE TIROIDES CON TRANSDUCTOR DE 7 MHZ O MAS",                                                                       
                "881201 ECOGRAFÍA DE MAMA, CON TRANSDUCTOR DE 7 MHZ O MAS",                                                                          
                "881301 ECOGRAFÍA DE TEJIDOS BLANDOS DE PARED ABDOMINAL Y DE PELVIS",                                                                
                "881302 ECOGRAFIA DE ABDOMEN TOTAL",                                                                                                 
                "881302 ECOGRAFÍA DE ABDOMEN TOTAL",                                                                                                 
                "881305 ECOGRAFÍA DE ABDOMEN SUPERIOR",                                                                                              
                "881305 ECOGRAFIA DE ABDOMEN TOTAL",                                                                                                 
                "881306 ECOGRAFIA DE HIGADO, PANCREAS, VÍA BILIAR Y VESICULA",                                                                      
                "881306 ECOGRAFÍA DE HIGADO, PÁNCREAS, VÍA BILIAR Y VESÍCULA",                                                                      
                "881313 ECOGRAFÍA DE ABDOMEN (PÍLORO)",                                                                                              
                "881332 ECOGRAFÍA DE VÍAS URINARIAS (RIÑONES, VEJIGA Y PRÓSTATA TRANSABDOMINAL)",                                                   
                "881362 ECOGRAFÍA DE TEJIDOS BLANDOS DE ABDOMEN CON ANÁLISIS DOPPLER",                                                               
                "881501 ECOGRAFÍA DE PRÓSTATA TRANSABDOMINAL",                                                                                       
                "881510 ECOGRAFÍA TESTICULAR CON TRANSDUCTOR DE 7 MHZ O MAS",                                                                        
                "881521 ECOGRAFÍA DE PENE CON TRANSDUCTOR DE 7 MHZ O MAS",                                                                           
                "881601 ECOGRAFÍA DE TEJIDOS BLANDOS EN LAS EXTREMIDADES SUPERIORES CON TRANSDUCTOR DE 7 MHZ O MAS",                                 
                "881602 ECOGRAFÍA DE TEJIDOS BLANDOS EN LAS EXTREMIDADES INFERIORES CON TRANSDUCTOR DE 7 MHZ O MAS",                                 
                "881610 ECOGRAFÍA ARTICULAR DE HOMBRO",                                                                                              
                "881611 ECOGRAFIA ARTICULAR DE CODO",                                                                                                
                "881613 ECOGRAFIA ARTICULAR DE MANO",                                                                                                
                "881620 ECOGRAFÍA ARTICULAR DE RODILLA",                                                                                             
                "881622 ECOGRAFIA ARTICULAR DE PIE",                                                                                                 
                "881630 ECOGRAFÍA ARTICULAR DE CADERA",                                                                                              
                "882112 ECOGRAFÍA DOPPLER DE VASOS DEL CUELLO",                                                                                      
                "882132 ECOGRAFÍA DOPPLER DE OTROS VASOS PERIFÉRICOS DEL CUELLO",                                                                    
                "882212 ECOGRAFÍA DOPPLER DE AORTA ABDOMINAL",                                                                                       
                "882222 ECOGRAFÍA DOPPLER DE ARTERIAS RENALES",                                                                                      
                "882262 ECOGRAFÍA DOPPLER DE ARTERIAS ILÍACA",                                                                                       
                "882294 ECOGRAFÍA DOPPLER CON EVALUACIÓN DE FLUJO SANGUÍNEO EN MASAS PÉLVICAS",                                                      
                "882296 ECOGRAFÍA DOPPLER CON EVALUACIÓN DE FLUJO SANGUÍNEO EN HIPERTENSIÓN PORTAL",                                                 
                "882308 ECOGRAFÍA DOPPLER DE VASOS ARTERIALES DE MIEMBROS INFERIORES",                                                               
                "882317ECOGRAFÍA DOPPLER DE VASOS VENOSOS DE MIEMBROS INFERIORES",                                                                   
                "882318 ECOGRAFÍA DOPPLER DE VASOS VENOSOS DE MIEMBRO INFERIOR",                                                                     
                "890225 CONSULTA DE PRIMERA VEZ POR ESPECIALISTA EN ALERGOLOGÍA",                                                                   
                "890325 CONSULTA DE CONTROL O DE SEGUIMIENTO POR ESPECIALISTA EN ALERGOLOGÍA",                                                       
                "895003 PRUEBA DE MESA BASCULANTE",                                                                                                  
                "930102 PRUEBA COGNITIVA (CADA UNA)",                                                                                                
                "940701 ADMINISTRACIÓN [APLICACIÓN] DE PRUEBA NEUROPSICOLÓGICA (CUALQUIER TIPO) (CADA UNA)",                                         
                "944301 TERAPIA DE REHABILITACIÓN COGNITIVA",                                                                                        
                "991202-INMUNOTERAPIA CON EXTRACTO ALERGÉNICO POR VÍA SUBCUTÁNEA.",                                                                  
                "991203-INMUNOTERAPIA CON EXTRACTO ALERGÉNICO POR VÍA SUBLINGUAL",
                "ESPIROMETRIA PGP"}

# ---------------------------------------------------------------------------
# 4) Procesar un archivo
# ---------------------------------------------------------------------------

def procesa_archivo(path: Path) -> pl.DataFrame:
    pdf = pd.read_excel(path, skiprows=5, dtype=str, engine="openpyxl")
    df = pl.from_pandas(pdf)
    df = df.select([c for c in df.columns if not c.startswith("Unnamed")])

    # Convertir fechas ----------------------------------------------------
    def limpia(col):
        return (
            pl.col(col)
              .str.replace(r" AM| PM", "")
              .str.strptime(pl.Datetime, "%d/%m/%Y %H:%M", strict=False)
        )
    df = df.with_columns([
        limpia("Fecha cita").alias("Fecha cita"),
        limpia("Fecha Asignación").alias("Fecha Asignación"),
    ])

    # Columnas derivadas --------------------------------------------------
    df = df.with_columns([
        pl.lit("Agendado").alias("ESTADO CITA 1"),
        pl.when(pl.col("Atendido").is_null())
          .then(pl.lit("Inasistente"))
          .otherwise(pl.lit("Atendido")).alias("ESTADO CITA 2"),
        pl.col("Fecha Asignación").dt.strftime("%b %d %Y %I:%M%p").str.replace_all(r" 0([1-9])", r" \1").alias("Fecha registro"),
        # mapeo Sede → Contrato sin parámetro deprecated
        pl.when(pl.col("Sede").is_in(list(CONTRATO.keys())))
          .then(pl.col("Sede").replace(CONTRATO))
          .otherwise(None)
          .alias("NOMBRE CONTRATO"),
        pl.when(pl.col("Examen").str.contains(PATRON_IMAGENO, literal=False))
          .then(pl.lit("Imagenología")).otherwise(None).alias("Servicio"),
        pl.when(pl.col("Examen").is_in(list(CODIGOS_PROC)))
          .then(pl.lit("Procedimiento")).otherwise(pl.col("Tipo Cita")).alias("Tipo Cita"),
    ])

    # Normalizar examen ---------------------------------------------------
    for patron, destino in NORMALIZA_EXAMEN:
        regex_pat = rf"(?i){patron}"
        df = df.with_columns([
            pl.when(pl.col("Examen").str.contains(regex_pat, literal=False))
              .then(pl.lit(destino))
              .otherwise(pl.col("Examen"))
              .alias("Examen")
        ])

    return df.filter(pl.col("Fecha Asignación").is_not_null())

# ---------------------------------------------------------------------------
# 5) Ejecutar en paralelo y unir
# ---------------------------------------------------------------------------
with ThreadPoolExecutor() as pool:
    dfs = list(tqdm(pool.map(procesa_archivo, files), total=len(files), desc="Procesando"))

df_final = pl.concat(dfs).lazy().collect()

# ---------------------------------------------------------------------------
# 6) Guardar Parquet
# ---------------------------------------------------------------------------
DESTINO.mkdir(parents=True, exist_ok=True)
output = DESTINO / "RptAppointmentListAppointment2_python.parquet"
df_final.write_parquet(output, compression="zstd")
print("✓ Parquet generado", output)
