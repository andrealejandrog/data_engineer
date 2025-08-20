import pytest
from airflow.models.dagbag import DagBag

#Simple tests to ensure that the DAGs are correctly defined and loaded.


# Basic sanity check to ensure that our DAGs are correctly imported.
def test_dag_bag_import_errors():
    """ 
    """
    dag_bag = DagBag(dag_folder='./dags', include_examples=False)
    assert not dag_bag.import_errors, "Errores de importación en el DagBag"


#Check that the DAG 'rick_and_morty_etl_pipeline' is present and has the correct number of tasks.
def test_dag_rick_and_morty_loaded():
    dag_bag = DagBag(dag_folder='./dags', include_examples=False)
    dag = dag_bag.get_dag(dag_id="rick_and_morty_etl_pipeline")
    assert dag is not None, "El DAG rick_and_morty_etl_pipeline no fue encontrado."
    assert len(dag.tasks) == 4, "El DAG debería tener 4 tareas."