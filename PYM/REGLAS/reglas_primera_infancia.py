import polars as pl
from itertools import chain, repeat
from pathlib import Path


# —————————————————— helper “rep” al estilo R ——————————————————
def rep(values, each):
    """
    • values puede ser escalar o lista.
    • each   puede ser escalar (repite cada valor 'each' veces)
              o lista paralela del mismo largo que values.
    """
    if not isinstance(values, list):
        values = [values]
    if isinstance(each, int):
        return list(chain.from_iterable(repeat(v, each) for v in values))
    else:  # each es lista
        return list(chain.from_iterable(repeat(v, n) for v, n in zip(values, each)))

# —————————————————— 1. Columna EDAD ——————————————————
edad = (
      rep("1 M",            4)
    + rep([f"{m} M" for m in range(2, 4)], 4)   # 2-3 M
    + rep([f"{m} M" for m in range(4, 6)], 4)   # 4-5 M
    + rep([f"{m} M" for m in range(6, 9)], 6)   # 6-8 M
    + rep([f"{m} M" for m in range(9,12)], 4)   # 9-11 M
    + rep([f"{m} M" for m in range(12,19)], 8)  # 12-18 M
    + rep([f"{m} M" for m in range(19,24)], 8)  # 19-23 M
    + rep([f"{m} M" for m in range(24,30)], 7)  # 24-29 M
    + rep([f"{m} M" for m in range(30,36)], 7)  # 30-35 M
    + rep(3, 8) + rep(4, 8) + rep(5, 8)         # 3,4,5 años
)
edad = [str(e) for e in edad]  
# —————————————————— 2. Columna NOMBRE_TECNOLOGIA ————————————
#  bloques breves reutilizados más abajo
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

b7 = ["EDUCACIÓN EN SALUD INDIVIDUAL",
      "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "SUPLEMENTACIÓN CON MICRONUTRIENTES",
      "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

b8 = ["EDUCACIÓN EN SALUD INDIVIDUAL",
      "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
      "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)",
      "SUPLEMENTACIÓN CON MICRONUTRIENTES",
      "DESPARASITACIÓN INTESTINAL",
      "ATENCIÓN EN SALUD POR ENFERMERIA",
      "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

final_block_3_5 = ["EDUCACIÓN EN SALUD INDIVIDUAL", "PROFILAXIS Y REMOCIÓN DE PLACA BACTERIANA",
                   "APLICACIÓN DE FLÚOR DE FORMA TÓPICA (BARNIZ O GEL)", "APLICACIÓN DE SELLANTES",
                   "SUPLEMENTACIÓN CON MICRONUTRIENTES", "DESPARASITACIÓN INTESTINAL",
                   "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA",
                   "ATENCIÓN EN SALUD BUCAL POR PROFESIONAL DE ODONTOLOGÍA"]

tecnologia = (
    ["EDUCACIÓN EN SALUD INDIVIDUAL", "SUPLEMENTACIÓN CON HIERRO",
     "ATENCIÓN POR PROFESIONAL DE ENFERMERÍA, MEDICINA GENERAL O NUTRICIÓN PARA LA PROMOCIÓN Y APOYO DE LA LACTANCIA MATERNA",
     "ATENCIÓN EN SALUD POR MEDICINA GENERAL O ESPECIALISTA EN PEDIATRIA"]
    + rep(b1, 2)    # 2–3 M
    + rep(b2, 2)    # 4–5 M
    + rep(b3, 3)    # 6-8 M
    + rep(b4, 3)    # 9-11 M
    + rep(b5, 7)    # 12-18 M
    + rep(b6, 5)    # 19-23 M
    + rep(b7, 6)    # 24-29 M
    + rep(b8, 6)    # 30-35 M
    + final_block_3_5  # 3, 4, 5 años
)

# —————————————————— 3. Columna FRECUENCIA ————————————————
frecuencia = (
      [6,12,12,12]
    + rep([12,12,12,12], 2)
    + rep([12,12,12,12], 2)
    + rep([12,12,12,12,12,12], 3)
    + rep([12,12,12,12], 3)
    + rep([12,12,6,6,12,6,12,12], 7)
    + rep([12,12,6,6,12,6,12,12], 5)
    + rep([12,6,6,6,6,12,12], 6)
    + rep([12,6,6,6,6,12,12], 6)
    + [12,6,6,12,6,6,12,12,
       12,6,6,12,6,6,12,12,
       12,6,6,12,6,6,12,12]
)

# —————————————————— 4. DataFrame Polars final ————————————————
reglas_primera_infancia_cerete = pl.DataFrame(
    {
        "EDAD":              edad,          # ahora todo texto
        "NOMBRE TECNOLOGIA": tecnologia,
        "frecuencia_meses":  frecuencia,
        "REGIONAL":          ["CERETE"] * len(edad),
    },
    strict=False   # ← Polars ya no se quejará si encuentra tipos mixtos
)


print(reglas_primera_infancia_cerete)