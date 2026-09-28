"""Small shims so the tests exercise the same behaviour on Airflow 2.x and 3.x."""

import inspect

from airflow.models import DagBag

try:  # Airflow 3
    from airflow.serialization.serialized_objects import DagSerialization as _DagSerializer
except ImportError:  # Airflow 2
    from airflow.serialization.serialized_objects import SerializedDAG as _DagSerializer


def serialize_dag(dag):
    """Serialize a DAG the way the scheduler / DAG processor does; raises on failure."""
    return _DagSerializer.to_dict(dag)


def load_dagbag(dag_folder):
    """Parse ``dag_folder`` without Airflow's bundled example DAGs."""
    kwargs = {"dag_folder": dag_folder}
    if "include_examples" in inspect.signature(DagBag.__init__).parameters:
        kwargs["include_examples"] = False
    return DagBag(**kwargs)
