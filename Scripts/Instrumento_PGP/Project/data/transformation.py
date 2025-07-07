import polars as pl
from consts import servicio_imageneologia,examenes_procedimiento,exact_exam_column, partial_exam_column

def date_transformation(data : pl.DataFrame) -> pl.DataFrame:
    """Transform the 'Fecha cita' column in the input DataFrame to a specific datetime format.
    Args:
        data (DataFrame): Input DataFrame containing 'Fecha cita' column.
    Returns:    
        DataFrame: DataFrame with transformed 'Fecha cita' column.
    """
    
    if not isinstance(data, pl.DataFrame):
        raise TypeError("Input data must be a polars DataFrame. Received {}".format(type(data)))

    if 'Fecha cita' not in data.columns:
        raise ValueError("Input DataFrame must contain 'Fecha cita' column.")

    data = data.with_columns([
        pl.col('Fecha cita')
        .str.strptime(pl.Datetime, format='%d/%m/%Y %I:%M %p', strict=False)
        .dt.strftime('%d/%m/%Y %H:%M')
        .alias('Fecha cita')
    ])


    data = data.with_columns([
        pl.col('Fecha Asignacion')
        .str.strptime(pl.Datetime, format='%d/%m/%Y %I:%M %p', strict=False)
        .dt.strftime('%d/%m/%Y %H:%M')
        .alias('Fecha Asignacion')
    ])

    data = data.with_columns([
        pl.col('Atendido')
        .str.strptime(pl.Datetime, format='%d/%m/%Y %I:%M %p', strict=False)
        .dt.strftime('%d/%m/%Y %H:%M')
        .alias('Atendido')
    ])

    return data


def status_book(data :pl.DataFrame) -> pl.DataFrame:
    """
    This function creates a new column called ESTADO CITA 2 in a Polars DataFrame based if the person has been attended or not.
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:
        DataFrame: DataFrame with the new 'ESTADO CITA 2' column.
    """
    data = data.with_columns(pl.when(
        pl.col('Atendido').is_null())
        .then(pl.lit("Inasistente"))
        .otherwise(pl.lit("Atendido"))
        .alias("ESTADO CITA 2")
        )
    return data


def contract_name_column(data : pl.DataFrame) -> pl.DataFrame:
    """
    This function creates a new column called NOMBRE CONTRATO (Contract Name) in a Polars DataFrame based on the values found in the Sede (Site/Location) column. The logic implements a hierarchical 
    categorization system that groups different healthcare facility locations into contract regions.
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:
        DataFrame: DataFrame with the new 'Nombre contrato' column.

    """
    data = data.with_columns([
        pl.when(pl.col('Sede').is_in([
                'SEDE PRIMARIA MONTERIA - MED', 
                'SEDE CENTRAL DE ESPECIALISTAS -UTC', 
                'SEDE PRIMARIA MONTERIA - UTC', 
                'SEDE PLANETA RICA - UTC'
            ])).then(pl.lit('MONTERIA'))
        .otherwise(
            pl.when(pl.col('Sede').is_in([
                    'SEDE SINCELEJO - UTS', 
                    'SEDE SINCELEJO - UTC'
                ])).then(pl.lit('SUCRE'))
            .otherwise(
                pl.when(pl.col('Sede').is_in([
                        'SEDE LORICA - UTC', 
                        'SEDE CERETÉ - UTC', 
                        'SEDE CERETE - MED'
                    ])).then(pl.lit('LORICA-CERETE'))
                .otherwise(pl.lit('OTRO'))
            )
        ).alias('NOMBRE CONTRATO')
    ])
    
    return data


def service_column(data : pl.DataFrame) -> pl.DataFrame:
    """
    This function creates a new column called service in based on a condition  with the examenes column
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:
        DataFrame: DataFrame with the new 'servicio' column.
    """
    condition = None

    for kw in servicio_imageneologia:
        expr = pl.col('Examen').str.contains(kw, literal=True)
        condition = expr if condition is None else condition | expr
        
        data = data.with_columns([
            pl.when(condition)
            .then(pl.lit("Imageonología")).alias('Servicio')
        ])

    return data


def exam_update(data : pl.DataFrame) -> pl.DataFrame:
    """
    This function udates the 'Tipo cita' column in base of the 'Examen' column.
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:
        DataFrame: DataFrame with the updated 'Tipo cita' column.
    """
    data = data.with_columns([
        pl.when(pl.col('Examen').is_in(examenes_procedimiento))
        .then(pl.lit("Procedimiento"))
        .otherwise(pl.col('Tipo Cita'))  
        .alias("Tipo Cita")
    ])


    return data


def exam_normalization(data: pl.DataFrame) -> pl.DataFrame:
    """
    This function normalizes the 'Examen' column in the DataFrame based on predefined mappings.
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:
        DataFrame: DataFrame with the normalized 'Examen' column.
    """
    expr = None

    # Exact matches
    for key, value in exact_exam_column.items():
        condition = pl.col('Examen').eq(key)
        expr + (
            pl.when(condition).then(pl.lit(value))
            if expr is None
            else expr.when(condition).then(pl.lit(value))
        )

    # Partial matches
    for key, value in partial_exam_column.items():
        condition = pl.col('Examen').str.contains(key, literal=True)
        expr = (
            pl.when(condition).then(pl.lit(value))
            if expr is None
            else expr.when(condition).then(pl.lit(value))
        )

    expr = expr.otherwise(pl.col('Examen'))

    data = data.with_columns([
        expr.alias('Examen')
    ])

    return data
        
    





def data_transformation(data : pl.DataFrame) -> pl.DataFrame:
    """Transform the input Dataframe into the desired format.
    Args:
        data (DataFrame): Input DataFrame to be transformed.
    Returns:    
        DataFrame: Transformed DataFrame.
    """
    data = data.with_columns(pl.lit('Agendado').alias('ESTADO CITA 1'))
    data = status_book(data)
    data = date_transformation(data)
    data = contract_name_column(data)
    data = service_column(data)
    data = exam_update(data)
    data = exam_normalization(data)
    data = data.filter(pl.col('Fecha Asignacion').is_not_null())

    return data

    
