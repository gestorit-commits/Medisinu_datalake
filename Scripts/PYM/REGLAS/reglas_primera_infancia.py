import polars as pl
from itertools import chain, repeat
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
OUT  = BASE / "REGLAS"
OUT.mkdir(exist_ok=True, parents=True)



# ———————————————————— 1. Definir bloques de tecnologías ————————————————————
b0 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO",
      "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA",
      "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b1 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO",
      "ATENCIÓN EN SALUD POR ENFERMERIA",
      "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA"]

b2 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO",
      "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA",
      "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b3 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL",
      "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "ATENCIÓN EN SALUD POR ENFERMERIA",
      "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b4 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL",
      "ATENCIÓN EN SALUD POR ENFERMERIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b5 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL",
      "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b6 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL",
      "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR ENFERMERIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b7 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "SUPLEMENTACIÓN CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b8 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "SUPLEMENTACIÓN CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final1 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
          "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "APLICACIÓN DE SELLANTES",
          "SUPLEMENTACIÓN CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
          "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
          "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final2 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
          "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "APLICACIÓN DE SELLANTES",
          "SUPLEMENTACIÓN CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
          "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final3 = final1  # mismo que final1

# ———————————————————— 2. Construcción fila por fila ————————————————————

freq_b0 = [6, 12, 12, 12]
freq_b1 = [12, 12, 12, 12]
freq_b2 = [12, 12, 12, 12]
freq_b3 = [12, 12, 12, 12, 12, 12]
freq_b4 = [12, 12, 12, 12]
freq_b5 = [12, 12, 6, 6, 12, 6, 12, 12]
freq_b6 = [12, 12, 6, 6, 12, 6, 12, 12]
freq_b7 = [12, 6, 6, 6, 6, 12, 12]
freq_b8 = [12, 6, 6, 6, 6, 12, 12]
freq_b9 = [12, 6, 6, 12, 6, 6, 12, 12]
freq_b10 = [12, 6, 6, 12, 6, 6, 12, 12]
freq_b11 = [12, 6, 6, 12, 6, 6, 12, 12]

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
add_bloque(["1 M"], b0, freq_b0)
add_bloque([f"{i} M" for i in range(2, 4)], b1,freq_b1, veces=2)
add_bloque([f"{i} M" for i in range(4, 6)], b2,freq_b2, veces=2)
add_bloque([f"{i} M" for i in range(6, 9)], b3,freq_b3, veces=3)
add_bloque([f"{i} M" for i in range(9, 12)], b4,freq_b4, veces=3)
add_bloque([f"{i} M" for i in range(12, 19)], b5,freq_b5, veces=7)
add_bloque([f"{i} M" for i in range(19, 24)], b6,freq_b6, veces=5)
add_bloque([f"{i} M" for i in range(24, 30)], b7,freq_b7, veces=6)
add_bloque([f"{i} M" for i in range(30, 36)], b8,freq_b8, veces=6)
add_bloque(["3"], final1,freq_b9)
add_bloque(["4"], final2,freq_b10)
add_bloque(["5"], final3,freq_b11)

# ———————————————————— 3. Crear DataFrame Polars ————————————————————
reglas_primera_infancia_cerete = pl.DataFrame({
    "EDAD": edad,
    "NOMBRE_TECNOLOGIA": tecnologia,
    "frecuencia_meses": frecuencia,
    "REGIONAL": regional
})

# SUCRE

# ———————————————————— 1. Definir bloques de tecnologías ————————————————————
b0 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO", "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b1 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA"]

b2 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO", "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]

b3 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL", "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b4 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b5 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b6 = ["TAMIZAJE PARA ANEMIA -HEMOGLOBINA", "EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "FORTIFICACIÓN CASERA CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b7 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b8 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final1 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "APLICACIÓN DE SELLANTES", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final2 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA", "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "APLICACIÓN DE SELLANTES", "DESPARASITACIÓN INTESTINAL", "ATENCIÓN EN SALUD POR ENFERMERIA", "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final3 = final1  # mismo que final1

# ———————————————————— 2. Construcción fila por fila ————————————————————

freq_b0 = [6, 12, 12, 12]
freq_b1 = [12, 12, 12, 12]
freq_b2 = [12, 12, 12, 12]
freq_b3 = [12, 12, 12, 12, 12, 12]
freq_b4 = [12, 12, 12, 12]
freq_b5 = [12, 12, 12, 6, 6, 6, 12, 12]
freq_b6 = [12, 12, 12, 6, 6, 6, 12, 12]
freq_b7 = [12, 6, 6, 6, 12, 12]
freq_b8 = [12, 6, 6, 6, 12, 12]
freq_b9 = [12, 6, 6, 12, 6, 12, 12]
freq_b10 = [12, 6, 6, 12, 6, 12, 12]
freq_b11 = [12, 6, 6, 12, 6, 12, 12]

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
add_bloque(["1 M"], b0, freq_b0)
add_bloque([f"{i} M" for i in range(2, 4)], b1,freq_b1, veces=2)
add_bloque([f"{i} M" for i in range(4, 6)], b2,freq_b2, veces=2)
add_bloque([f"{i} M" for i in range(6, 9)], b3,freq_b3, veces=3)
add_bloque([f"{i} M" for i in range(9, 12)], b4,freq_b4, veces=3)
add_bloque([f"{i} M" for i in range(12, 19)], b5,freq_b5, veces=7)
add_bloque([f"{i} M" for i in range(19, 24)], b6,freq_b6, veces=5)
add_bloque([f"{i} M" for i in range(24, 30)], b7,freq_b7, veces=6)
add_bloque([f"{i} M" for i in range(30, 36)], b8,freq_b8, veces=6)
add_bloque(["3"], final1,freq_b9)
add_bloque(["4"], final2,freq_b10)
add_bloque(["5"], final3,freq_b11)

# ———————————————————— 3. Crear DataFrame Polars ————————————————————
reglas_primera_infancia_sucre = pl.DataFrame({
    "EDAD": edad,
    "NOMBRE_TECNOLOGIA": tecnologia,
    "frecuencia_meses": frecuencia,
    "REGIONAL": regional
})

reglas_primera_infancia = pl.concat([reglas_primera_infancia_cerete,reglas_primera_infancia_sucre])
reglas_primera_infancia = reglas_primera_infancia.unique()


reglas_primera_infancia.write_parquet(
            OUT / "reglas_primera_infancia.parquet",
            compression="zstd"
        )