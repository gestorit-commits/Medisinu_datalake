import polars as pl
from datetime import date
import time
from contextlib import contextmanager
from src.dispatcher.file_dispatcher import dispacher, extract_txt, \
                                            ficha_tecnica_cerete,ficha_tecnica_sucre,\
                                                actualizar_actividades,reglas_primera_infancia, \
                                                reglas_juventud, reglas_adolescencia, reglas_adultez, \
                                                reglas_infancia, reglas_vejez

from src.data.transformation import build_personas_actualizadas, \
                                    ficha_tecnica,ajusta_edad_grupo_vida, \
                                    cruce_fichas_personas,unificado_general, \
                                    fechas_contratos, construccion_historico_actividades, \
                                    simulacion_edades_mensuales,cruce_actividades_construccion_final
@contextmanager
def timer(msg: str):
    start = time.perf_counter()
    yield
    elapsed = time.perf_counter() - start
    print(f"⏱️  {msg:<35} {elapsed:8.2f} s")

with timer("Personas"):
    personas = dispacher()
    personas = build_personas_actualizadas(extract_txt(), personas)
with timer("Fichas tecnicas"):    
    df_ficha_tecnica_sucre,df_ficha_tecnica_cerete = ficha_tecnica(ficha_tecnica_sucre,ficha_tecnica_cerete)
with timer("unificado"):
    personas = ajusta_edad_grupo_vida(personas)
    unificado = cruce_fichas_personas(personas,df_ficha_tecnica_cerete ,df_ficha_tecnica_sucre )
with timer("Unificado General"):
    unif_pi   = actualizar_actividades(unificado, reglas_primera_infancia)
    unif_inf  = actualizar_actividades(unificado, reglas_infancia)
    unif_ado  = actualizar_actividades(unificado, reglas_adolescencia)
    unif_juv  = actualizar_actividades(unificado, reglas_juventud)
    unif_adul = actualizar_actividades(unificado, reglas_adultez)
    unif_vej  = actualizar_actividades(unificado, reglas_vejez)
    df_unificado_general = unificado_general(unif_pi,unif_inf,unif_ado,unif_juv,unif_adul,unif_vej)
with timer("BASE_PYM(1)"):
    BASE_PYM = fechas_contratos(df_unificado_general)
with timer("Edades filtradas"):
    reglas_expandidas = construccion_historico_actividades(reglas_primera_infancia,reglas_infancia,reglas_adolescencia,reglas_juventud,reglas_adultez,reglas_vejez)
    edades_filtradas = simulacion_edades_mensuales(BASE_PYM,reglas_expandidas)
with timer("Base historica"):
    base_historica = cruce_actividades_construccion_final(edades_filtradas,reglas_expandidas,BASE_PYM)
    print(base_historica.shape)
    print(base_historica)







