# The official Airflow image plus the Keycloak auth manager (doc 06 s6.2: Airflow takes its rights from Keycloak), which the
# official image does not ship. Spark jobs are submitted by the cncf-kubernetes provider that is already in it.
# deltalake: the DAG schema_apply writes the empty log of a new table (no Spark needed).
# The DAGs are not in the image: git-sync brings them from the folder dags/ of this repository.
FROM apache/airflow:3.2.2
RUN pip install --no-cache-dir "apache-airflow==3.2.2" "apache-airflow-providers-keycloak==0.14.0" "deltalake==1.7.0"
