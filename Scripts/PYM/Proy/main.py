import polars as pl
from datetime import date
import time
from contextlib import contextmanager

pl.Config.set_engine_affinity("streaming")

from src.dispatcher.file_dispatcher import dispacher, extract_txt, \
                                            ficha_tecnica_cerete,ficha_tecnica_sucre,\
                                                actualizar_actividades,reglas_primera_infancia, \
                                                reglas_juventud, reglas_adolescencia, reglas_adultez, \
                                                reglas_infancia, reglas_vejez

from src.data.transformation import build_personas_actualizadas, \
                                    ficha_tecnica,ajusta_edad_grupo_vida, \
                                    cruce_fichas_personas,unificado_general, \
                                    fechas_contratos, construccion_historico_actividades, \
                                    simulacion_edades_mensuales,cruce_actividades_construccion_final, \
                                    actividades_por_paciente, fecha_tope, codigo_diario_tablero_pym, \
                                    build_pym_general,laboratorios,build_base_medicamentos, fortificacion, \
                                    base_preservativos,construir_indicador_1,construir_indicador_2,construir_indicador_3,construir_indicador_4,construir_indicador_5,construir_indicador_6,construir_indicador_7,construir_indicador_8,construir_indicador_9,construir_indicador_10,construir_indicador_11,construir_indicador_12,construir_indicador_13,construir_indicador_14,construir_indicador_15,construir_indicador_16,construir_indicador_17,construir_indicador_18,construir_indicador_19,construir_indicador_20,construir_indicador_21,construir_indicador_22,construir_indicador_23,construir_indicador_24,construir_indicador_25,construir_indicador_33,construir_indicador_34, \
                                    base_indicadores, base_pym_final,ajustes_adicionales

@contextmanager
def timer(msg: str):
    start = time.perf_counter()
    yield
    elapsed = time.perf_counter() - start
    print(f"⏱️  {msg:<35} {elapsed:8.2f} s")

with timer("Completo"):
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

    with timer("Base historica_actividades_por paciente"):
        base_historica_actividades_paciente = actividades_por_paciente(base_historica)

    with timer("Base historica_fecha_tope"):
        base_historica_fecha_tope = fecha_tope(base_historica_actividades_paciente)

    with timer("CODIGO DIARIO PARA TABLERO PYM"):
        nombre = codigo_diario_tablero_pym(base_historica_fecha_tope)

    with timer("BASE ESTADO CITA - CORREGUIR NOMBRE DE EXAMEN - UNION BASES FINALES"):
        BASE_PYM_GENERAL = build_pym_general(base_historica_fecha_tope)

    with timer("Laboratorios"):
        BASE_PYM_GENERAL = laboratorios(base_historica_fecha_tope,BASE_PYM_GENERAL)
    
    with timer("Medicamentos"):
        BASE_MEDICAMENTOS = build_base_medicamentos()
    
    with timer("Fortificacion"):
        BASE_FORTIFICACION = fortificacion(BASE_MEDICAMENTOS,base_historica_fecha_tope,BASE_PYM_GENERAL)
    
    with timer("Perservativos"):
        BASE_PRESERVATIVOS = base_preservativos(BASE_MEDICAMENTOS,base_historica_fecha_tope,BASE_FORTIFICACION)        
    
    with timer("indicadores"):
        indicador1 = construir_indicador_1(BASE_PRESERVATIVOS)
        indicador2 = construir_indicador_2(BASE_PRESERVATIVOS)
        indicador3 = construir_indicador_3(BASE_PRESERVATIVOS)
        indicador4 = construir_indicador_4(BASE_PRESERVATIVOS)
        indicador5 = construir_indicador_5(BASE_PRESERVATIVOS)
        indicador6 = construir_indicador_6(BASE_PRESERVATIVOS)
        indicador7 = construir_indicador_7(BASE_PRESERVATIVOS)
        indicador8 = construir_indicador_8(BASE_PRESERVATIVOS)
        indicador9 = construir_indicador_9(BASE_PRESERVATIVOS)
        indicador10 = construir_indicador_10(BASE_PRESERVATIVOS)
        indicador11 = construir_indicador_11(BASE_PRESERVATIVOS)
        indicador12 = construir_indicador_12(BASE_PRESERVATIVOS)
        indicador13 = construir_indicador_13(BASE_PRESERVATIVOS)
        indicador14 = construir_indicador_14(BASE_PRESERVATIVOS)
        indicador15 = construir_indicador_15(BASE_PRESERVATIVOS)
        indicador16 = construir_indicador_16(BASE_PRESERVATIVOS)
        indicador17 = construir_indicador_17(BASE_PRESERVATIVOS)
        indicador18 = construir_indicador_18(BASE_PRESERVATIVOS)
        indicador19 = construir_indicador_19(BASE_PRESERVATIVOS)
        indicador20 = construir_indicador_20(BASE_PRESERVATIVOS)
        indicador21 = construir_indicador_21(BASE_PRESERVATIVOS)
        indicador22 = construir_indicador_22(BASE_PRESERVATIVOS)
        indicador23 = construir_indicador_23(BASE_PRESERVATIVOS)
        indicador24 = construir_indicador_24(BASE_PRESERVATIVOS)
        indicador25 = construir_indicador_25(BASE_PRESERVATIVOS)
        indicador33 = construir_indicador_33(BASE_PRESERVATIVOS)
        indicador34 = construir_indicador_34(BASE_PRESERVATIVOS)

        BASE_INDICADORES = base_indicadores(indicador1, indicador2, indicador3, indicador4, indicador5,indicador6, indicador7, indicador8, indicador9, indicador10,indicador11, indicador12, indicador13, indicador14, indicador15,indicador16, indicador17, indicador18, indicador19, indicador20,indicador21, indicador22, indicador23, indicador24, indicador25,indicador33, indicador34)

    with timer("Base Global con indicadores"):
        BASE_PYM_FINAL = base_pym_final(BASE_PRESERVATIVOS,BASE_INDICADORES)       

    with timer("Ajustes adicionales"):
        BASE_PYM_FINAL = ajustes_adicionales(BASE_PYM_FINAL)   
   


