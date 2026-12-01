# Databricks notebook source
# DBTITLE 1,Descripción del job
# MAGIC %md
# MAGIC # E-commerce — job mensual (v4.0)
# MAGIC Se esperan 4 archivos en `incoming`: los 3 catálogos y la fact mensual `FACT_TABLE_YYYYMM.csv`
# MAGIC (ej. `FACT_TABLE_202611.csv`). Define `ANIO` y `MES` (1–12); deben coincidir con el YYYYMM del
# MAGIC archivo y todas las filas de la fact deben pertenecer a ese mes, si no el lote se rechaza.
# MAGIC Carga en Snowflake: si el periodo ANIO/MES ya existe se borra y se inserta (REPLACE); si no existe
# MAGIC solo se agrega (APPEND), en una sola transacción, sin duplicados. `MES=ALL` ya no se admite y
# MAGIC `FORCE_REPROCESS` ya no es necesario (se ignora; se conserva por compatibilidad).
# MAGIC Las dos celdas siguientes instalan `snowflake-connector-python` y `cryptography` y reinician
# MAGIC Python; si la tarea ya las tiene como librerías, se pueden omitir. El cómputo necesita además el
# MAGIC conector Spark de Snowflake y acceso al scope documentado en README.
# MAGIC Tras validar el lote, el ETL crea si faltan los tres catálogos y la fact Snowflake (DDL manual en
# MAGIC `conf/snowflake_business_tables.sql`). El preflight valida el import antes de escribir tablas y
# MAGIC registra la versión y las rutas de los módulos.
# MAGIC El seguimiento de productos sin catálogo está en `notebooks/monitor_missing_products`.

# COMMAND ----------

# MAGIC %pip install "snowflake-connector-python>=3.12,<5" "cryptography>=44,<51"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Parámetros
# Edit these variables manually before running the notebook.
# ANIO/MES must match the fact file name FACT_TABLE_YYYYMM.csv (e.g. FACT_TABLE_202611.csv -> 2026, 11).
ANIO = 2026
MES = 10  # 1–12. MES="ALL" is no longer supported.
FORCE_REPROCESS = False  # Ignored since 4.0: an existing period is always replaced automatically.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

# Databricks injects these objects into the notebook namespace.
spark = globals()["spark"]
dbutils = globals()["dbutils"]
display = globals()["display"]

from src.main import run_pipeline
from src.transform import validate_parameters

# Fail before starting a pipeline attempt if notebook parameters are incomplete.
ANIO, MES, FORCE_REPROCESS = validate_parameters(ANIO, MES, FORCE_REPROCESS)

# COMMAND ----------

# Exceptions propagate so Databricks marks the task as failed when appropriate.
run_record = run_pipeline(ANIO, MES, FORCE_REPROCESS, spark=spark, dbutils=dbutils)

# COMMAND ----------

# DBTITLE 1,Resumen del run
print(f"RUN_ID={run_record['RUN_ID']} | STATUS={run_record['STATUS']} | ANIO={ANIO} | MES={MES}")
display(
    spark.createDataFrame(
        [
            (
                run_record["RUN_ID"],
                run_record["STATUS"],
                ANIO,
                MES,
                run_record["SOURCE_ROWS"],
                run_record["STAGING_ROWS"],
                run_record["TRANSFORMED_ROWS"],
                run_record["TARGET_ROWS_BEFORE"],
                run_record["TARGET_ROWS_AFTER"],
            )
        ],
        "RUN_ID string, STATUS string, ANIO int, MES int, SOURCE_ROWS long, STAGING_ROWS long, "
        "TRANSFORMED_ROWS long, TARGET_ROWS_BEFORE long, TARGET_ROWS_AFTER long",
    )
)