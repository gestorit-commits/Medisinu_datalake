import polars as pl
from itertools import chain, repeat
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
OUT  = BASE / "REGLAS"
OUT.mkdir(exist_ok=True, parents=True)



# ———————————————————— 1. Definir bloques de tecnologías ————————————————————
b0 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b1 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA"]

b2 = ["ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL"]

b3 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA"]

b4 = ["APLICACIÓN DE SELLANTES", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "TAMIZAJE PARA ANEMIA -HEMOGLOBINA - HEMATOCRITO", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "EDUCACIÓN EN SALUD INDIVIDUAL"]

b5 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA", "TAMIZAJE PARA ANEMIA -HEMOGLOBINA - HEMATOCRITO"]


# ———————————————————— 2. Construcción fila por fila ————————————————————

freq_b0 = [12, 12, 6, 12, 6, 12]
freq_b1 = [12, 12, 6, 12, 6, 12]
freq_b2 = [12, 12, 6, 6, 12, 12]
freq_b3 = [12, 12, 6, 12, 6, 12]
freq_b4 = [12, 12, 12, 12, 6, 6, 12]
freq_b5 = [12, 12, 6, 12, 6, 12, 12]


edad, tecnologia, frecuencia, regional = [], [], [], []

# helper
def add_bloque(edades, bloque, frecuencias, veces=1):
    for _ in range(veces):
        for e in edades:
            for tech, freq in zip(bloque, frecuencias):
                edad.append(e)
                tecnologia.append(tech)
                frecuencia.append(freq)
                regional.append("CERETE")

# Edades en formato texto, como en R
add_bloque([6], b0, freq_b0)
add_bloque([7], b1,freq_b1)
add_bloque([8], b2,freq_b2)
add_bloque([9], b3,freq_b3)
add_bloque([10], b4,freq_b4)
add_bloque([11], b5,freq_b5)


# ———————————————————— 3. Crear DataFrame Polars ————————————————————
reglas_infancia_cerete = pl.DataFrame({
    "EDAD": edad,
    "NOMBRE_TECNOLOGIA": tecnologia,
    "frecuencia_meses": frecuencia,
    "REGIONAL": regional
})

# SUCRE

# ———————————————————— 1. Definir bloques de tecnologías ————————————————————
b0 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b1 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA"]

b2 = ["ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL"]

b3 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA"]

b4 = ["APLICACIÓN DE SELLANTES", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "TAMIZAJE PARA ANEMIA -HEMOGLOBINA - HEMATOCRITO", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "EDUCACIÓN EN SALUD INDIVIDUAL"]

b5 = ["APLICACIÓN DE SELLANTES", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "ATENCIÓN EN SALUD POR ENFERMERIA", "TAMIZAJE PARA ANEMIA -HEMOGLOBINA - HEMATOCRITO"]


# ———————————————————— 2. Construcción fila por fila ————————————————————

freq_b0 = [12, 12, 6, 12, 6, 12]
freq_b1 = [12, 12, 6, 12, 6, 12]
freq_b2 = [12, 12, 6, 6, 12, 12]
freq_b3 = [12, 12, 6, 12, 6, 12]
freq_b4 = [12, 12, 12, 12, 6, 6, 12]
freq_b5 = [12, 12, 6, 12, 6, 12, 12]


edad, tecnologia, frecuencia, regional = [], [], [], []

# helper
def add_bloque(edades, bloque, frecuencias, veces=1):
    for _ in range(veces):
        for e in edades:
            for tech, freq in zip(bloque, frecuencias):
                edad.append(e)
                tecnologia.append(tech)
                frecuencia.append(freq)
                regional.append("SUCRE")

# Edades en formato texto, como en R
add_bloque([6], b0, freq_b0)
add_bloque([7], b1,freq_b1)
add_bloque([8], b2,freq_b2)
add_bloque([9], b3,freq_b3)
add_bloque([10], b4,freq_b4)
add_bloque([11], b5,freq_b5)

# ———————————————————— 3. Crear DataFrame Polars ————————————————————
reglas_infancia_sucre = pl.DataFrame({
    "EDAD": edad,
    "NOMBRE_TECNOLOGIA": tecnologia,
    "frecuencia_meses": frecuencia,
    "REGIONAL": regional
})

reglas_infancia = pl.concat([reglas_infancia_cerete,reglas_infancia_sucre])
reglas_infancia = reglas_infancia.unique()
reglas_infancia = reglas_infancia.with_columns(reglas_infancia["EDAD"].cast(pl.Utf8).alias("EDAD"))


reglas_infancia.write_parquet(
            OUT / "reglas_infancia.parquet",
            compression="zstd"
        )