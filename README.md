# E-commerce — Databricks / Snowflake (v4.0)

ETL mensual en Python y PySpark para cuatro CSV de e-commerce: tres catálogos y una fact
con un solo mes. Valida el lote completo, conserva snapshots de catálogos, carga el mes en
Delta y Snowflake **sin duplicados**, registra el resultado en `PIPELINE_RUNS` y permite
consultar QA sin los archivos originales.

## Flujo mensual

1. Deposita los 4 CSV en `dbfs:/FileStore/tables/ecomm_dph/incoming`.
2. En `notebooks/job_ecommerce_danone.py` define `ANIO` y `MES` (1–12) del archivo
   `FACT_TABLE_YYYYMM.csv` y ejecuta todas las celdas.
3. El job valida el lote. Cualquier ERROR detiene la carga sin escribir tablas de negocio.
4. Carga catálogos y fact en Delta (`hive_metastore.ecomm_dph`).
5. En Snowflake (`PRD_MDP.MDP_STG`), en una sola transacción:
   * actualiza los tres catálogos con MERGE por `RUN_ID` + ID;
   * cuenta las filas de `ANIO/MES` en la fact:
     * **si existen** las borra y luego inserta el mes nuevo (`load_action=REPLACE`);
     * **si no existen** solo inserta (`load_action=APPEND`);
   * concilia filas, montos y joins, y hace COMMIT (ROLLBACK si algo falla).
6. Mueve los CSV a `current` y escribe una fila en `PRD_MDP.MDP_STG.PIPELINE_RUNS`.
7. Ejecuta `notebooks/qa_ecommerce_danone.py` con el mismo `ANIO/MES`.

Cargar dos veces el mismo mes reemplaza ese mes; los demás meses no cambian.

## Archivos de entrada

Exactamente estos cuatro archivos (sin distinguir mayúsculas):

| Dataset | Nombre del archivo |
| --- | --- |
| Fact mensual | `FACT_TABLE_YYYYMM.csv` (ej. `FACT_TABLE_202611.csv`) |
| Catálogo EDP | `2004_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_EDP.csv` (también `edp_2004_...`) |
| Catálogo Waters | `2006_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_PET_BEC.csv` |
| Tiendas | `TBL_BI_BQ_CAT_ECOMM_POS.csv` |

* El `YYYYMM` del nombre debe coincidir con `ANIO`/`MES`; si no, falla `FILE_PERIOD`.
* Todas las filas de la fact deben ser de ese mes; si hay otras, falla
  `SOURCE_PERIOD_MATCHES_FILE` y se rechaza el lote (no se descartan filas).
* Un archivo faltante, repetido o inesperado invalida el lote. Se ignoran directorios y
  archivos temporales o de sistema (`.`, `_`, `~`, `.tmp`, `.partial`).
* Conserva una copia de tus CSV: si falla, el lote se borra de `incoming`.

### Contrato de columnas

| Dataset | Columnas y tipos |
| --- | --- |
| Fact | `TIME_ID`, `ID_STORE`, `ID_INTERNO`: Long; `UNIDADES`, `MONTO`: Double nullable |
| EDP y Waters | `ID_INTERNO`, `UPC`, `ID_IMPORT`: Long; `FACTOR_CONVERSION`: Double nullable; `NOMBRE`, `MARCA`, `CATEGORIA`, `DESCRIPCION`, `EMPAQUE`, `FABRICANTE`, `SABOR`, `TAMANO`: String |
| Tiendas | `ID_STORE`: Long; `TYPE`, `CADENA`, `CANAL`: String |

* CSV UTF-8, separado por coma, con cabecera y un registro por línea; sin inferencia de esquema.
* `TIME_ID` usa un solo formato por archivo: `YYYYMM` o `YYYYMMDD`.
* Columnas faltantes, extra, vacías o duplicadas: ERROR. Orden distinto: WARNING.
* `UNIDADES`, `MONTO` y `FACTOR_CONVERSION` aceptan vacío, `NULL`, `NONE`, `N/A`, `NA` y `-`
  como NULL (WARNING `NULLABLE_*`). En IDs y campos obligatorios esos valores son ERROR.
* `FACTOR_CONVERSION = 0` se guarda como NULL con WARNING `ZERO_FACTOR_CONVERSION_AS_NULL`
  (las muestras muestran ID_INTERNO/UPC/ID_IMPORT). Un factor negativo es ERROR
  (`POSITIVE_FACTOR_CONVERSION`). Números mal formados, NaN o infinito: ERROR.
* Los textos se limpian (Unicode NFC, espacios repetidos, BOM, caracteres invisibles o de
  control) y cada cambio genera WARNING `SANITIZED_<COLUMNA>`. Texto con codificación dañada: ERROR.
* `NORMALIZED_BU` (EDP o WATERS) se deriva del catálogo al que pertenece cada `ID_INTERNO`.

## Validaciones

| Regla | Severidad |
| --- | --- |
| Lote de 4 archivos, nombres y periodo `FILE_PERIOD` | ERROR |
| Filas de la fact fuera de `ANIO/MES` (`SOURCE_PERIOD_MATCHES_FILE`) | ERROR |
| Duplicados de `ID_INTERNO`, `UPC`, `ID_IMPORT` o `ID_STORE` en catálogos | ERROR |
| Productos en ambos catálogos o sin catálogo; tiendas sin catálogo | ERROR |
| Multiplicación de filas en joins | ERROR |
| Filas repetidas en la fact (`EXACT_FACT_DUPLICATE`, `DUPLICATE_BUSINESS_KEY`) | WARNING, se conservan |
| Unidades o montos negativos (devoluciones/ajustes) | WARNING, se conservan |

Los resultados se guardan en `hive_metastore.ecomm_dph.ecommerce_validation_results`:

```sql
SELECT LOGICAL_DATASET, SOURCE_FILE_NAME, VALIDATION_RULE, COLUMN_NAME,
       VALIDATION_STATUS, AFFECTED_ROWS, ERROR_DESCRIPTION, SAMPLE_RECORDS_JSON
FROM hive_metastore.ecomm_dph.ecommerce_validation_results
WHERE RUN_ID = '<run_id>'
  AND VALIDATION_STATUS IN ('WARNING', 'FAIL');
```

Si la salida del notebook se trunca (`max output size exceeded`), usa esta consulta para ver
los FAIL del `RUN_ID`.

## Carga

* **Delta:** los catálogos guardan historia por `RUN_ID` (`IS_ACTIVE`, `VALID_FROM_UTC`,
  `VALID_TO_UTC`). `fact_ecommerce_staging` y `fact_ecommerce_danone` reemplazan solo el mes con
  `replaceWhere ANIO/MES`.
* **Snowflake:** se crean las tablas si faltan y tablas staging transitorias por `RUN_ID`. La
  transacción hace los MERGE de catálogos y el APPEND o REPLACE de la fact descrito arriba,
  verifica que no queden filas del mes tras el DELETE y concilia contra staging. El DDL va
  fuera de la transacción. Las staging se eliminan al terminar.
* **Métricas:** `BUSINESS_METRICS_JSON.snowflake_metrics` en `PIPELINE_RUNS` incluye
  `load_action`, `existing_period_rows`, `target_rows_before` y `target_rows_after`.
* No hay transacción distribuida entre Delta, Snowflake y DBFS: si algo falla después de un
  commit, vuelve a cargar el mismo mes y se reemplaza.

Comprobación rápida de duplicados en Snowflake:

```sql
SELECT ANIO, MES, COUNT(*) AS FILAS, COUNT(DISTINCT RUN_ID) AS RUNS
FROM PRD_MDP.MDP_STG.FACT_ECOMMERCE_DANONE
GROUP BY ANIO, MES
ORDER BY ANIO, MES;
```

Cada mes debe tener un solo `RUN_ID`.

## Fallos y reintentos

* **Error de validación:** `VALIDATION_FAILED`; se guardan los hallazgos y se borra el lote de
  `incoming`.
* **Falla técnica:** `FAILED`; se intenta borrar el lote y se propaga el error original.
* **Reintento:** vuelve a subir los cuatro CSV y ejecuta el mismo `ANIO/MES`. Cada intento
  tiene un `RUN_ID` nuevo. Un mes ya cargado se reemplaza automáticamente.
* Si falla el registro en `PIPELINE_RUNS` después de una carga exitosa, el job falla. Revisa
  ese `RUN_ID` en Snowflake antes de repetir: no se reintenta automáticamente.

## Ejecutar

### Notebook del job

Edita la celda de parámetros de `notebooks/job_ecommerce_danone.py`:

```python
ANIO = 2026
MES = 11  # 1–12, debe coincidir con FACT_TABLE_YYYYMM.csv
FORCE_REPROCESS = False  # Se ignora desde 4.0; se mantiene por compatibilidad
```

`MES="ALL"` ya no se admite para cargas. Los parámetros se validan antes de tocar archivos.

### Job programado

* Tarea **Notebook** con origen Git (`https://github.com/danielbep94/ecomm-etl.git`, rama
  `main`) y `notebooks/job_ecommerce_danone.py`.
* Opcional: segunda tarea con `notebooks/qa_ecommerce_danone.py`, dependiente de la primera.
* Configura `max_concurrent_runs = 1`; ningún otro proceso debe escribir estos destinos.
* Instala `snowflake-connector-python>=3.12,<5` y `cryptography>=44,<51` como librerías
  de la tarea, o el wheel del proyecto.

### Desde Python o script

```python
from src.main import run_pipeline

record = run_pipeline(anio=2026, mes=11, spark=spark, dbutils=dbutils)
print(record["RUN_ID"], record["STATUS"])
```

```bash
python src/main.py --anio 2026 --mes 11
```

## QA

`notebooks/qa_ecommerce_danone.py` es de solo lectura: no usa `incoming` ni modifica tablas.

```python
ANIO = 2026
MES = 11          # 1–12, o "ALL" para revisar todo el año
FAIL_ON_QA_ERROR = True
RUN_ID = None
LOGICAL_DATASET = None
BU = None
ID_INTERNO = None
ID_STORE = None
```

* Devuelve, entre otros, `qa_joined_ecommerce_data` (fact cruzada con productos y tiendas del
  mismo `RUN_ID`), `qa_sales_summary` (`ANIO, MES, CADENA, MARCA, UNIDADES, VENTAS`), las
  conciliaciones Delta/Snowflake y `qa_final_status` (`PASS`, `PASS_WITH_WARNINGS` o `FAIL`).
* Con `FAIL_ON_QA_ERROR=True`, un `FAIL` hace fallar la tarea después de mostrar los resultados.
* Desde Python: `run_qa_validation(2026, 11, spark=spark, dbutils=dbutils)`.

## Configuración

Todos los nombres están en `conf/settings.py`:

| Elemento | Valor |
| --- | --- |
| Hive schema | `ecomm_dph` |
| Incoming / Current | `dbfs:/FileStore/tables/ecomm_dph/incoming` / `.../current` |
| Delta | `catalog_edp`, `catalog_waters`, `catalog_store`, `fact_ecommerce_staging`, `fact_ecommerce_danone`, `ecommerce_validation_results` |
| Snowflake | `PRD_MDP.MDP_STG`: `CATALOG_EDP`, `CATALOG_WATERS`, `CATALOG_STORE`, `FACT_ECOMMERCE_DANONE` |
| Tracking | `PRD_MDP.MDP_STG.PIPELINE_RUNS` |
| Snowflake host | `danonenam.east-us-2.azure.snowflakecomputing.com` |
| Warehouse / Role | `PRD_MDP_ANL_WH` / `PRD_MDP` |

Credenciales: el scope `DAN-AM-P-KVT800-R-MDP-DB` debe tener `snowflake-user` y
`Snowflake-Private-Key` (RSA sin cifrar, PEM o PKCS8 DER en base64). No hay secretos en el repo.

Estructura de las tablas Snowflake: [SNOWFLAKE_TABLES.md](SNOWFLAKE_TABLES.md) y
[conf/snowflake_business_tables.sql](conf/snowflake_business_tables.sql). `PIPELINE_RUNS`,
la base de datos y el schema deben existir.

## Requisitos en Databricks

* Cómputo clásico con Hive Metastore y DBFS FileStore (no Serverless ni Spark Connect).
  Databricks Runtime 16.4 LTS o compatible, Python >= 3.10.
* Conector Spark de Snowflake (`net.snowflake.spark.snowflake`) disponible en el Runtime.
* Conector Python en el mismo entorno que ejecuta el notebook:

  ```python
  %pip install "snowflake-connector-python>=3.12,<5" "cryptography>=44,<51"
  ```

  y en otra celda `dbutils.library.restartPython()`. El job comprueba el import antes de leer
  los CSV.
* Permisos: lectura/escritura en DBFS y tablas Hive; en Snowflake SELECT/INSERT/DELETE en la
  fact, SELECT/INSERT/UPDATE en los catálogos, CREATE TABLE y SELECT/INSERT en `PIPELINE_RUNS`.

## Mantenimiento

### Reset de tablas de prueba

`tests/reset_ecommerce_test_tables` **borra todas las filas** de las cinco tablas Delta de negocio
y de las cuatro tablas Snowflake. Conserva `PIPELINE_RUNS`, `ecommerce_validation_results` y los CSV.
No forma parte del job.

1. Detén los jobs y otros escritores.
2. Ejecuta el notebook una vez; debe mostrar nueve tablas con `ROWS_AFTER=0`.
3. Sube los cuatro CSV y ejecuta el job, por ejemplo `ANIO=2026`, `MES=11`.

### Productos de la fact sin catálogo

`notebooks/monitor_missing_products` reconstruye
`hive_metastore.ecomm_dph.fact_products_missing_in_catalog` a partir de los hallazgos
`UNMATCHED_PRODUCT_ROWS` y marca cada `ID_INTERNO` como `RESOLVED` o `PENDING` según los
catálogos activos. Se ejecuta aparte; no forma parte del job.

### Tablas de versiones anteriores

Tablas vacías con el esquema 3.0 (UNIDADES Long, columnas SKU/BU) se actualizan solas. Una tabla
con datos y esquema distinto se rechaza y requiere migración manual.

## Pruebas

```bash
python -m pip install -e '.[dev]'
pytest -q
```

Las pruebas usan una sesión Spark local (requiere Java) y simulan Snowflake con
`tests/snowflake_fakes.py`; no consultan la cuenta real. Las pruebas con escritura Delta real
requieren `ECOMM_TEST_DELTA_JARS`. En un cluster Databricks la sesión local no arranca: usa la
sesión Spark del cluster para las pruebas de transform/load.

## Estructura del repositorio

```text
ecomm-etl/
├── conf/        settings.py, credentials.py, snowflake_business_tables.sql
├── logs/        logger.py
├── src/         extract.py, transform.py, load.py, run_tracking.py, main.py
├── notebooks/   _bootstrap, job_ecommerce_danone, qa_ecommerce_danone, monitor_missing_products
├── tests/       pruebas pytest, snowflake_fakes.py, reset_business_tables.py y notebook reset_ecommerce_test_tables
├── SNOWFLAKE_TABLES.md
├── pyproject.toml
└── README.md
```
