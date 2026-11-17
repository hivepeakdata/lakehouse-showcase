# Local Airflow for development, screenshots and demos (airflow design D1 D): the versions MWAA
# Serverless runs (Airflow 3.0.6 on Python 3.12, Amazon provider 9.38.0, dag-factory 1.0.0).
FROM apache/airflow:3.0.6-python3.12
RUN pip install --no-cache-dir \
      "apache-airflow==3.0.6" \
      "apache-airflow-providers-amazon==9.38.0" \
      "dag-factory==1.0.0" \
      "boto3==1.43.1"
