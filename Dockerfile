# Extend the official Apache Airflow image
FROM apache/airflow:2.10.2

# Copy requirements if you have any additional Python packages
# COPY requirements.txt /requirements.txt
# RUN pip install --no-cache-dir -r /requirements.txt

# Install openpyxl (as specified in docker-compose.yaml)
RUN pip install --no-cache-dir openpyxl

# Copy your DAGs
COPY --chown=airflow:root dags /opt/airflow/dags

# Copy any additional files (plugins, config, etc.)
# COPY --chown=airflow:root plugins /opt/airflow/plugins
# COPY --chown=airflow:root config /opt/airflow/config

# Set working directory
WORKDIR /opt/airflow
