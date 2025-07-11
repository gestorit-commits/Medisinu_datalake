from src.dispatcher.file_dispatcher import dispacher, extract_txt, \
                                            ficha_tecnica_cerete,ficha_tecnica_sucre,\
                                                actualizar_actividades,reglas_primera_infancia, \
                                                reglas_juventud, reglas_adolescencia, reglas_adultez, \
                                                reglas_infancia, reglas_vejez

from src.data.transformation import build_personas_actualizadas, \
                                    ficha_tecnica,ajusta_edad_grupo_vida, \
                                    cruce_fichas_personas,unificado_general


personas = dispacher()
personas = build_personas_actualizadas(extract_txt(), personas)
df_ficha_tecnica_sucre,df_ficha_tecnica_cerete = ficha_tecnica(ficha_tecnica_sucre,ficha_tecnica_cerete)
personas = ajusta_edad_grupo_vida(personas)
unificado = cruce_fichas_personas(personas,df_ficha_tecnica_cerete ,df_ficha_tecnica_sucre )
unif_pi   = actualizar_actividades(unificado, reglas_primera_infancia)
unif_inf  = actualizar_actividades(unificado, reglas_infancia)
unif_ado  = actualizar_actividades(unificado, reglas_adolescencia)
unif_juv  = actualizar_actividades(unificado, reglas_juventud)
unif_adul = actualizar_actividades(unificado, reglas_adultez)
unif_vej  = actualizar_actividades(unificado, reglas_vejez)
print("personas",personas.shape)
print("unificado",unificado.shape)
print("unif_primera",unif_pi.shape)
print("unif_infantil",unif_inf.shape)
print("unif_adolescencia",unif_ado.shape)
print("unif_juventud",unif_juv.shape)
print("unif_adultez",unif_adul.shape)
print("unif_vejez",unif_vej.shape)

df_unificado_general = unificado_general(unif_pi,unif_inf,unif_ado,unif_juv,unif_adul,unif_vej)
print("df_unificado_general",df_unificado_general.shape)




