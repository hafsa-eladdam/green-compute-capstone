FROM apache/airflow:3.3.1

# Environnement Python separe pour la collecte et dbt (evite les conflits avec Airflow).
# Versions identiques a celles du poste : collect/requirements.txt, dbt-core 1.13.0b1.
RUN python -m venv /home/airflow/pipeline-venv \
 && /home/airflow/pipeline-venv/bin/pip install --no-cache-dir \
    requests==2.32.3 PyYAML==6.0.2 python-dotenv==1.2 \
    google-cloud-storage==2.18.2 google-cloud-bigquery==3.26.0 \
    dbt-core==1.13.0b1 dbt-bigquery==1.12.4