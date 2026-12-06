from datetime import datetime
from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    schedule=None,                      # lancement manuel uniquement
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apprentissage"],
)
def hello_airflow():
    @task
    def dire_bonjour():
        print("Bonjour Airflow")

    @task
    def compter_fichiers():
        from pathlib import Path
        n = len(list(Path("/opt/airflow/data/incoming").glob("transactions_*.csv")))
        print(f"{n} fichiers dans data/incoming")
        return n

    dire_bonjour() >> compter_fichiers()


hello_airflow()