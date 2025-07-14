from polars import DataFrame
df_1 = DataFrame(data = {
    'ID': [1,2,3,4],
    'NAME': ['A', 'B', 'C', 'D'],
    'VALUE': [10, 20, 30, 40]
})

df_2 = df_1.clone()