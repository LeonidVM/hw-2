# Образ Airflow + dbt.
# dbt ставится в отдельное виртуальное окружение /opt/dbt_venv, чтобы его зависимости
# не конфликтовали с зависимостями самого Airflow (рекомендуемая практика).
FROM apache/airflow:2.10.5-python3.11

COPY requirements.txt /tmp/requirements-dbt.txt

USER root
RUN python3 -m venv /opt/dbt_venv \
 && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
 && chown -R airflow:root /opt/dbt_venv
USER airflow
