"""DAG minimal de vérification de l'environnement (smoke test). Aucune logique métier."""
import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="hello_bikeflow",
    description="Smoke test : deux tâches echo",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["bikeflow", "smoke"],
) as dag:
    hello = BashOperator(task_id="hello", bash_command='echo "Bonjour BikeFlow"')
    done = BashOperator(task_id="done", bash_command='echo "Environnement Airflow OK"')

    hello >> done
