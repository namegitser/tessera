# Airflow 3.3.1 for Tessera (P06; decision #27: the newest version Amazon MWAA supports).
# Airflow and its providers come from Airflow's official constraints; Tessera's own job
# dependencies are NOT installed here: airflow-init builds them into a separate venv from the
# mounted repo (`uv sync --frozen`), so the two dependency sets never mix (decision #27).
FROM apache/airflow:3.3.1-python3.12

USER root
# JDK 17: the jobs run PySpark 3.5 in local mode inside the task process (decision #1).
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /usr/local/bin/uv
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
# Mount points for named volumes (job venv, uv cache, Spark's Ivy jar cache). A new volume copies
# these folders' ownership: group 0 writable, because the container runs as the host uid with gid 0.
RUN mkdir -p /opt/tessera-venv /opt/feast-venv /opt/uv-cache /home/airflow/.ivy2 \
 && chown -R airflow:0 /opt/tessera-venv /opt/feast-venv /opt/uv-cache /home/airflow/.ivy2 \
 && chmod -R g+rwX /opt/tessera-venv /opt/feast-venv /opt/uv-cache /home/airflow/.ivy2

USER airflow
COPY requirements.txt constraints-3.12.txt /tmp/airflow/
RUN pip install --no-cache-dir -r /tmp/airflow/requirements.txt -c /tmp/airflow/constraints-3.12.txt
