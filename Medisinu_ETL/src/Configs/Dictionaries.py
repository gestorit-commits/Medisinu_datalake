# Ejecucion configuration 
EJECUCION_COLUMN_NAMES = ['ID','FECHA','CUP']

EJECUCION_SHEETS = {
    "AC" : [3,4,5],
    "AP" : [3,4,5],
    "AM" : [3,14,5]
}

EJECUCION_MAP_COLUMN_EVENT = {
    'PGP SINCELEJO SUBSIDIADO.xlsx': 'SINC_SUB_PGP',
    'PGP SINCELEJO CONTRIBUTIVO.xlsx': 'SINC_CONT_PGP',
    'PGP MTR.xlsx': 'MONT_PGP',
    'PGP LRC - CRT.xlsx': 'LOR_CRT_PG'
}

MAP_MONTHS = {
    1 : 'ENERO',
    2 : 'FEBRERO',
    3 : 'MARZO',
    4 : 'ABRIL',
    5 : 'MAYO',
    6 : 'JUNIO',
    7 : 'JULIO',
    8 : 'AGOSTO',
    9 : 'SEPTIEMBRE',
    10: 'OCTUBRE',
    11: 'NOVIEMBRE',
    12: 'DICIEMBRE'
}

INSTRUMENTO_COLS = [
    'Tipo',
    'Documento',
    'Paciente',
    'Atendido',
    'Profesional',
    'Observación de cancelación',
    'No. Autorización',
    'Fecha cita',
    'Tipo Cita',
    'Tiempo de cita',
    'Examen',
    'Consultorio',
    'ID',
    'Estado',
    'Sede',
    'Entidad',
    'Contrato',
    'Plan',
    'Regimen',
    'Edad',
    'Género',
    'Teléfono',
    'Email',
    'Fecha Asignación',
    'Usuario Asignación',
    'Usuario Creación',
    'Ingreso',
    'Estado de ingreso',
    'Observaciones'
]

INSTRUMENTO_INDEX_COLS = [
    1,    # B: Tipo
    2,    # C: Documento (CDE merged)
    5,    # F: Paciente (FGHIJK merged)
    11,   # L: Atendido (LM merged)
    13,   # N: Profesional
    14,   # O: Observación
    15,   # P: No. Autorización
    16,   # Q: Fecha cita
    17,   # R: Tipo Cita
    18,   # S: Tiempo de cita
    19,   # T: Examen
    20,   # U: Consultorio
    21,   # V: ID
    22,   # W: Estado
    23,   # X: Sede
    24,   # Y: Entidad
    25,   # Z: Contrato
    26,   # AA: Plan
    27,   # AB: Regimen
    28,   # AC: Edad
    29,   # AD: Género
    30,   # AE: Teléfono
    31,   # AF: Email
    32,   # AG: Fecha Asignación
    33,   # AH: Usuario Asignación
    34,   # AI: Usuario Creación
    35,   # AJ: Ingreso
    36,   # AK: Estado de ingreso
    37,   # AL: Observaciones
]

CONTRACT_DICTIONARY = {
    # Montería
    'SEDE PRIMARIA MONTERIA - MED': 'MONTERIA',
    'SEDE CENTRAL DE ESPECIALISTAS -UTC': 'MONTERIA', 
    'SEDE PRIMARIA MONTERIA - UTC': 'MONTERIA',
    'SEDE PLANETA RICA - UTC': 'MONTERIA',
    
    # Sincelejo
    'SEDE SINCELEJO - UTS': 'SINCELEJO',
    'SEDE SINCELEJO - UTC': 'SINCELEJO',
    
    # Lorica-Cerete
    'SEDE LORICA - UTC': 'LORICA-CERETE',
    'SEDE CERETÉ - UTC': 'LORICA-CERETE', 
    'SEDE CERETE - MED': 'LORICA-CERETE'
}

IMAGENEOLOGIA_SERVICES = [
    "ECOGRA",
    "ECOGRAFÍA",
    "radiograf",
    "TOMOGRAF",
    "FARINGOGRAFÍA",
    "FISTULOGRAFÍA",
    "OSTEODENSITOMETRÍA",
    "ESPECTROSCOPIA",
    "ARTROGRAFÍA",
    "SIALOGRAFÍA",
    "GALACTOGRAFÍA",
    "DOPPLER",
    "ELASTOGRAFÍA",
    "FLEBOGRAFÍA",
    "RESONANCIA",
    "HISTEROSALPINGOGRAFÍA",
    "URETROCISTOGRAFÍA",
    "UROGRAFÍA",
    "URETROGRAFÍA",
    "PIELOGRAFÍA",
    "ELECTROMIOGRAFÍA",
    "URETEROGRAFÍA"
]