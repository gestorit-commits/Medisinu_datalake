import pandas as pd

df_1 = pd.DataFrame(data={
    'MES': ['Enero', 'Febrero', 'Mazro'],
    'CUP': ['73893778', '4783478', '47834788'],
    'ANIO': [2023, 2023, 2023],
    'ID': [1, 2, 3],
    'EVENTO': ['Evento1', 'Evento2', 'Evento3'],
    'total': [100, 200, 300]
})

df_2 = df_1.copy()