import pandas as pd
from pandas import DataFrame
import time

def map_months_and_year(df : DataFrame) -> DataFrame | None:
    df['ANO'] = df['FECHA'].dt.year
    df['MES'] = df['FECHA'].dt.month_name(locale='es_ES').str.upper()

    return df[['MES','CUP','ANO','ID','EVENTO']]

start_time = time.time()
ap_ac_cols = [3,4,5]
am_cols = [3,14,5]
am_cols_names = ['ID','CUP','FECHA']


df_general_subsidiado = pd.ExcelFile('PGP SINCELEJO SUBSIDIADO.xlsx')

df_sinc_subsidiadoAC = pd.read_excel(df_general_subsidiado,'AC',usecols=ap_ac_cols)
df_sinc_subsidiadoAM = pd.read_excel(df_general_subsidiado,'AM',usecols=am_cols)
df_sinc_subsidiadoAP = pd.read_excel(df_general_subsidiado,'AP',usecols=ap_ac_cols)


df_sincelejo_contributivo = pd.ExcelFile('PGP SINCELEJO CONTRIBUTIVO.xlsx')

df_sinc_contributivoAC = pd.read_excel(df_sincelejo_contributivo,'AC',usecols=ap_ac_cols)
df_sinc_contributivoAM = pd.read_excel(df_sincelejo_contributivo,'AM', usecols=am_cols)
df_sinc_contributivoAP = pd.read_excel(df_sincelejo_contributivo,'AP',usecols=ap_ac_cols)


df_pgp_mtr = pd.ExcelFile('PGP MTR.xlsx')

df_pgp_AC = pd.read_excel(df_pgp_mtr,'AC',usecols=ap_ac_cols)
df_pgp_AM = pd.read_excel(df_pgp_mtr,'AM',usecols=am_cols)
df_pgp_AP = pd.read_excel(df_pgp_mtr,'AP',usecols=ap_ac_cols)

df_pgp_lrc = pd.ExcelFile('PGP LRC - CRT.xlsx')

df_lrc_AC = pd.read_excel(df_pgp_lrc,'AC',usecols=ap_ac_cols)
df_lrc_AM = pd.read_excel(df_pgp_lrc,'AM',usecols=am_cols)
df_lrc_AP = pd.read_excel(df_pgp_lrc,'AP',usecols=ap_ac_cols)

df_sinc_contributivoAC = df_sinc_contributivoAC.rename(columns={'CUPS': 'CUP'})
df_sinc_contributivoAP = df_sinc_contributivoAP.rename(columns={'CUPS':'CUP'})


df_sinc_subsidiadoAM.columns = am_cols_names
df_sinc_contributivoAM.columns = am_cols_names
df_pgp_AM.columns = am_cols_names
df_lrc_AM.columns = am_cols_names




df_sinc_contributivoAC['EVENTO'] = 'SINC_CONT_PGP'
df_sinc_contributivoAM['EVENTO'] = 'SINC_CONT_PGP'
df_sinc_contributivoAP['EVENTO'] = 'SINC_CONT_PGP'

df_sinc_subsidiadoAC['EVENTO'] = 'SINC_SUB_PGP'
df_sinc_subsidiadoAM['EVENTO'] = 'SINC_SUB_PGP'
df_sinc_subsidiadoAP['EVENTO'] = 'SINC_SUB_PGP'

df_pgp_AC['EVENTO'] = 'MONT_PGP'
df_pgp_AM['EVENTO'] = 'MONT_PGP'
df_pgp_AP['EVENTO'] = 'MONT_PGP'

df_lrc_AC['EVENTO'] = 'LOR_CRT_PG'
df_lrc_AM['EVENTO'] = 'LOR_CRT_PG'
df_lrc_AP['EVENTO'] = 'LOR_CRT_PG'




cols = ['MES','CUP','ANO','ID','EVENTO']
global df_final
df_final = pd.DataFrame(None,columns=cols)

"""
total_sinc_subsidiado = len(df_sinc_subsidiadoAC) + len(df_sinc_subsidiadoAP) + len(df_sinc_subsidiadoAM)
total_sinc_contributivo = len(df_sinc_contributivoAC) + len(df_sinc_contributivoAP) + len(df_sinc_contributivoAM)
total_pgp = len(df_pgp_AC) + len(df_pgp_AP) + len(df_pgp_AM)
total_lrc = len(df_lrc_AC) + len(df_lrc_AP) + len(df_lrc_AM)
total = total_sinc_contributivo + total_sinc_subsidiado + total_pgp + total_lrc

print("Total Sincelejo Subsidiado (AC + AP):", total_sinc_subsidiado)
print("Total Sincelejo Contributivo (AC + AP):", total_sinc_contributivo)
print("Total PGP (AC + AP):", total_pgp)
print("Total LRC (AC + AP):", total_lrc)

print(f'Total {total}')
"""





df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAP)],ignore_index=True)

#assert len(df_final) == total_sinc_subsidiado, 'No se han cargado correctamente las filas en el dataframe'

df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAP)],ignore_index=True)

#assert len(df_final) == total_sinc_contributivo + total_sinc_subsidiado, f'No se han cargado correctamente las filas en el dataframe {total_sinc_subsidiado+total_sinc_contributivo} es diferente a {len(df_final)}'

df_final = pd.concat([df_final,map_months_and_year(df_pgp_AC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_pgp_AM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_pgp_AP)],ignore_index=True)


#assert len(df_final) == total_sinc_contributivo + total_sinc_subsidiado + total_pgp, f'No se han cargado correctamente las filas en el dataframe{total_sinc_subsidiado+total_sinc_contributivo+total_pgp} es diferente a {len(df_final)}'

df_final = pd.concat([df_final,map_months_and_year(df_lrc_AC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_lrc_AM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_lrc_AP)],ignore_index=True)

#assert len(df_final) == total_sinc_contributivo + total_sinc_subsidiado + total_pgp + total_lrc, f'No se han cargado correctamente las filas en el dataframe{total_sinc_subsidiado+total_sinc_contributivo+total_pgp+total_lrc} es diferente a {len(df_final)}'

#assert total == len(df_final) , "No se encuentran los mismos valores en el dataframe"

end_time = time.time()
print(df_final.groupby(['MES','CUP','ANO','EVENTO']).size().reset_index(name='total'))

print(f'Tiempo de ejecución:{end_time - start_time}')

