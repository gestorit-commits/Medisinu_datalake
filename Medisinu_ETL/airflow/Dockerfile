FROM apache/airflow:2.7.1

USER root

# Actualizar paquetes e instalar dependencias necesarias
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        procps \
        curl \
        apt-transport-https \
        gnupg \
        lsb-release \
        unixodbc-dev \
        openjdk-11-jdk \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Agregar el repositorio de Microsoft
RUN curl https://packages.microsoft.com/keys/microsoft.asc | apt-key add - \
    && curl https://packages.microsoft.com/config/debian/10/prod.list > /etc/apt/sources.list.d/mssql-release.list

# Instalar ODBC Driver 17 for SQL Server
RUN apt-get update \
    && ACCEPT_EULA=Y apt-get install -y msodbcsql17 \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Configurar JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Verificar instalación de Java
RUN java -version && javac -version

USER airflow

# Instalar dependencias de Python
RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    pyodbc \
    sqlalchemy \
    pandas \
    openpyxl \
    xlrd