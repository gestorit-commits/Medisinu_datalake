import pandas as pd
from pandas import DataFrame
from sql_save import save_to_sql
import time
 
def map_months_and_year(df : DataFrame) -> DataFrame | None:
    df['ANIO'] = df['FECHA'].dt.year
    df['MES'] = df['FECHA'].dt.month_name(locale='es_ES').str.upper()
 
    return df[['MES','CUP','ANIO','ID','EVENTO']]
 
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
 
 
 
 
cols = ['MES','CUP','ANIO','ID','EVENTO']
global df_final
df_final = pd.DataFrame(None,columns=cols)
 
df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_subsidiadoAP)],ignore_index=True)
 
 
 
df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_sinc_contributivoAP)],ignore_index=True)
 
 
df_final = pd.concat([df_final,map_months_and_year(df_pgp_AC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_pgp_AM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_pgp_AP)],ignore_index=True)
 
 
 
df_final = pd.concat([df_final,map_months_and_year(df_lrc_AC)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_lrc_AM)],ignore_index=True)
df_final = pd.concat([df_final,map_months_and_year(df_lrc_AP)],ignore_index=True)
 
end_time = time.time()
df_final = df_final.groupby(['MES','CUP','ANIO','EVENTO']).size().reset_index(name='total')
 
 
print(df_final.head(10))
 
print(f'Tiempo de ejecución:{end_time - start_time}')
 
save_to_sql(df_final)
 