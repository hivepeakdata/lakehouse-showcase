"""Load the rendered workflows (airflow/local/workflows) through dag-factory, as Serverless does."""

from dagfactory import load_yaml_dags

load_yaml_dags(globals_dict=globals(), dags_folder="/opt/airflow/workflows", suffix=[".yaml"])
