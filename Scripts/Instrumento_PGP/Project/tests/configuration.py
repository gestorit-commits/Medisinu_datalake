import polars as pl
from sqlalchemy import create_engine
import os
from dotenv import load_dotenv
 
 
load_dotenv()
 
USER = os.getenv('USER')
PASSWORD = os.getenv('PASSWORD')
SERVER = os.getenv('SERVER')
DATABASE = os.getenv('DATABASE')
TABLE = os.getenv('TABLE')
 
connection_string = f"mysql+pymysql://{USER}:{PASSWORD}@{SERVER}/{DATABASE}"
engine = create_engine(connection_string)
 
with engine.connect() as connection:
    query = f"SELECT * FROM {TABLE}"
    df_1 = pl.read_database(query, connection)
 
df_2 = df_1.clone()
 
import polars as pl
 
data = pl.DataFrame([
    {
        "Tipo": "CC",
        "Documento": "123456789",
        "Paciente": "Juan Pérez",
        "Atendido": "2025-07-15 08:30:00",
        "Profesional": "Dra. Gómez",
        "Observacion_de_Cancelacion": None,
        "No_Autorizacion": "AUT12345",
        "Fecha_cita": "2025-07-20 10:00:00",
        "Tipo_Cita": "General",
        "Tiempo_de_cita": 30,
        "Examen": "Sangre",
        "Consultorio": "101",
        "ID": 1,
        "Estado": "Agendada",
        "Sede": "Centro Médico Norte",
        "Entidad": "EPS Salud",
        "Contrato": "C123",
        "Plan": "Básico",
        "Regimen": "Contributivo",
        "Edad": 30,
        "Genero": "Masculino",
        "Telefono": "3011234567",
        "Email": "juan@example.com",
        "Fecha_Asignacion": "2025-07-14 09:00:00",
        "Usuario_Asignacion": "asistente1",
        "Usuario_Creacion": "admin",
        "Ingreso": 1001,
        "Estado_de_Ingreso": "Activo",
        "Observaciones": "Paciente puntual",
        "ESTADO_CITA_1": "Confirmada",
        "ESTADO_CITA_2": "N/A",
        "NOMBRE_CONTRATO": "Contrato EPS",
        "Servicio": "Medicina General"
    },
    {
        "Tipo": "TI",
        "Documento": "987654321",
        "Paciente": "Ana Ruiz",
        "Atendido": None,
        "Profesional": "Dr. López",
        "Observacion_de_Cancelacion": "Paciente no asistió",
        "No_Autorizacion": "AUT67890",
        "Fecha_cita": "2025-07-21 14:00:00",
        "Tipo_Cita": "Especialista",
        "Tiempo_de_cita": 45,
        "Examen": "Rayos X",
        "Consultorio": "202",
        "ID": 2,
        "Estado": "Cancelada",
        "Sede": "Clínica Sur",
        "Entidad": "EPS Vida",
        "Contrato": "C456",
        "Plan": "Complementario",
        "Regimen": "Subsidiado",
        "Edad": 25,
        "Genero": "Femenino",
        "Telefono": "3027654321",
        "Email": "ana@example.com",
        "Fecha_Asignacion": "2025-07-13 11:00:00",
        "Usuario_Asignacion": "asistente2",
        "Usuario_Creacion": "admin2",
        "Ingreso": 1002,
        "Estado_de_Ingreso": "Cancelado",
        "Observaciones": None,
        "ESTADO_CITA_1": "No asistió",
        "ESTADO_CITA_2": "Cancelada",
        "NOMBRE_CONTRATO": "Contrato Plus",
        "Servicio": "Radiología"
    }
])
 
df_3 = pl.DataFrame([
    {
        "Tipo": "CE",
        "Documento": "1122334455",
        "Paciente": "Carlos Mendoza",
        "Atendido": "2025-07-10 09:00:00",
        "Profesional": "Dra. Torres",
        "Observacion_de_Cancelacion": None,
        "No_Autorizacion": "AUT54321",
        "Fecha_cita": "2025-07-18 09:00:00",
        "Tipo_Cita": "Odontología",
        "Tiempo_de_cita": 60,
        "Examen": "Limpieza dental",
        "Consultorio": "303",
        "ID": 3,
        "Estado": "Completada",
        "Sede": "Consultorio Norte",
        "Entidad": "EPS OralCare",
        "Contrato": "C789",
        "Plan": "OdontoPlus",
        "Regimen": "Contributivo",
        "Edad": 40,
        "Genero": "Masculino",
        "Telefono": "3001122333",
        "Email": "carlos@example.com",
        "Fecha_Asignacion": "2025-07-09 15:00:00",
        "Usuario_Asignacion": "asistente3",
        "Usuario_Creacion": "admin3",
        "Ingreso": 1003,
        "Estado_de_Ingreso": "Finalizado",
        "Observaciones": "Muy satisfecho",
        "ESTADO_CITA_1": "Finalizada",
        "ESTADO_CITA_2": "Atendida",
        "NOMBRE_CONTRATO": "Plan Odonto",
        "Servicio": "Odontología"
    },
    {
        "Tipo": "RC",
        "Documento": "5566778899",
        "Paciente": "Lucía Gómez",
        "Atendido": None,
        "Profesional": "Dra. Herrera",
        "Observacion_de_Cancelacion": "Reprogramó por fuerza mayor",
        "No_Autorizacion": "AUT99999",
        "Fecha_cita": "2025-07-25 16:00:00",
        "Tipo_Cita": "Psicología",
        "Tiempo_de_cita": 45,
        "Examen": "Terapia individual",
        "Consultorio": "404",
        "ID": 4,
        "Estado": "Reprogramada",
        "Sede": "Clínica Central",
        "Entidad": "EPS Bienestar",
        "Contrato": "C321",
        "Plan": "MentalCare",
        "Regimen": "Subsidiado",
        "Edad": 35,
        "Genero": "Femenino",
        "Telefono": "3045566778",
        "Email": "lucia@example.com",
        "Fecha_Asignacion": "2025-07-14 13:00:00",
        "Usuario_Asignacion": "asistente4",
        "Usuario_Creacion": "admin4",
        "Ingreso": 1004,
        "Estado_de_Ingreso": "Pendiente",
        "Observaciones": "Solicita reprogramación",
        "ESTADO_CITA_1": "Reprogramada",
        "ESTADO_CITA_2": "En espera",
        "NOMBRE_CONTRATO": "Salud Mental",
        "Servicio": "Psicología"
    }
])
 