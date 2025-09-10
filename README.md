# Discagem Data Pipeline (PySpark + Airflow)

Pipeline de dados para processar registros de discagem em bronze/silver/gold,
com schema explícito, regras de qualidade e agregações. Orquestração por Airflow (opcional).

## Execução local
```
pip install -r requirements.txt
python -m src.main --run-date 2025-08-31
```
