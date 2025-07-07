import polars as pl
from polars import DataFrame

cols_excel = [0,1,4,10,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36]
columns_excel = ['Tipo','Documento','Paciente','Atendido','Profesional','Observacion de Cancelacion','No. Autorizacion', \
           'Fecha cita','Tipo Cita','Tiempo de cita','Examen','Consultorio','ID','Estado','Sede','Entidad','Contrato',\
           'Plan','Regimen','Edad','Genero','Telefono','Email','Fecha Asignacion','Usuario Asignacion','Usuario Creacion',\
            'Ingreso','Estado de Ingreso','Observaciones']

def read_file(path : str) -> DataFrame:
    df = pl.read_excel(
        path, 
        engine='calamine',
        has_header=False,
        columns=cols_excel,
        read_options={"skip_rows":6}
    )

    df.columns = columns_excel

    print(f"Archivo {path} leído correctamente con {df.shape[0]} filas y {df.shape[1]} columnas.")

    return df

    