# Airflow image for the `airflow` and `airflow-scheduler` services
# (docker-compose.yml, `build: ./airflow`). M0.2, option B + separate venv.
# dbt project files are not copied in: they are mounted from ./dbt_config.
#
# Why a custom image: the stock image re-runs `pip install` of
# _PIP_ADDITIONAL_REQUIREMENTS on every container start (~87 s, see
# PROJECT_STATUS.md) and re-resolves versions each time. Here the install
# happens once, at `docker compose build`, with every version pinned.
FROM apache/airflow:2.9.1

# --- 1. Airflow's own extras (replaces _PIP_ADDITIONAL_REQUIREMENTS) -------
# Pinning apache-airflow in the same command stops pip from upgrading or
# downgrading Airflow itself while it resolves the other packages.
# The official constraints file is not used: for 2.9.1 it pins
# apache-airflow-providers-trino to 5.6.3, which conflicts with the 5.7.0
# the DAG already runs on.
RUN pip install --no-cache-dir \
        "apache-airflow==2.9.1" \
        "apache-airflow-providers-trino==5.7.0" \
        "minio==7.2.20"

# --- 2. dbt in its own virtual environment ----------------------------------
# Installing dbt into Airflow's Python would upgrade 8 of Airflow's libraries
# (e.g. protobuf 4.25 -> 6.33, click 8.1 -> 8.5). A separate venv keeps the
# two dependency trees apart: Airflow never imports dbt, it only runs the
# `dbt` executable as a subprocess.
# dbt-core is pinned explicitly: pinning only the adapter let pip pull a
# newer, mismatched dbt-core.
ENV DBT_VENV=/home/airflow/dbt-venv
RUN python -m venv "$DBT_VENV" \
    && "$DBT_VENV/bin/pip" install --no-cache-dir \
        "dbt-core==1.12.7" \
        "dbt-trino==1.12.0"

# Expose only the dbt executable on PATH, not the whole venv, so `python`
# and `pip` still mean Airflow's interpreter.
USER root
RUN ln -s "$DBT_VENV/bin/dbt" /usr/local/bin/dbt
USER airflow
