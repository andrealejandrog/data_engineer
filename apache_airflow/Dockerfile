FROM apache/airflow:2.8.1


# only when you need to install OS packages
# USER root
# COPY packages.txt .
# RUN apt-get update && xargs apt-get install -y < packages.txt

USER airflow
# Instala librerías de Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt