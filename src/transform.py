"""Pure Spark validation, transformations and persisted-data QA; no table writes."""

import calendar
import datetime as dt
import json
import math
import re
import unicodedata
from decimal import Decimal, InvalidOperation
from functools import reduce

from pyspark.sql import functions as F
from pyspark.sql import types as T

from conf import settings as C
from src.run_tracking import PipelineError, metrics_to_json, utc_now


class ValidationError(PipelineError):
    pass


VALIDATION_SCHEMA = T.StructType(
    [
        T.StructField("RUN_ID", T.StringType()),
        T.StructField("PIPELINE_NAME", T.StringType()),
        T.StructField("ANIO", T.IntegerType()),
        T.StructField("MES", T.IntegerType()),
        *[
            T.StructField(name, T.StringType())
            for name in (
                "LOGICAL_DATASET",
                "SOURCE_FILE_NAME",
                "VALIDATION_CATEGORY",
                "VALIDATION_RULE",
                "VALIDATION_STATUS",
                "SEVERITY",
                "COLUMN_NAME",
                "KEY_VALUE",
            )
        ],
        T.StructField("AFFECTED_ROWS", T.LongType()),
        T.StructField("ERROR_DESCRIPTION", T.StringType()),
        T.StructField("SAMPLE_RECORDS_JSON", T.StringType()),
        T.StructField("VALIDATION_TIMESTAMP_UTC", T.TimestampType()),
    ]
)
ERROR_TYPES = {
    "FILE_DISCOVERY": "FILE_DISCOVERY_ERROR",
    "FILE_NAME": "FILE_NAME_ERROR",
    "SCHEMA": "SCHEMA_VALIDATION_ERROR",
    "TYPE": "TYPE_VALIDATION_ERROR",
    "MANDATORY": "MANDATORY_FIELD_VALIDATION_ERROR",
    "DUPLICATE": "DUPLICATE_VALIDATION_ERROR",
    "CROSS_CATALOG": "CROSS_CATALOG_VALIDATION_ERROR",
    "REFERENTIAL": "REFERENTIAL_VALIDATION_ERROR",
    "PERIOD": "PERIOD_VALIDATION_ERROR",
    "DUPLICATE_PERIOD": "DUPLICATE_PERIOD_VALIDATION_ERROR",
}


class ValidationReport:
    def __init__(self, spark, run_id, anio=None, mes=None):
        self.spark, self.run_id, self.anio, self.mes = spark, run_id, anio, None if mes == "ALL" else mes
        self.records, self.detail_frames = [], []
        self.persisted = False

    def add(
        self,
        dataset,
        rule,
        affected=0,
        *,
        category="MANDATORY",
        severity="ERROR",
        column=None,
        description=None,
        sample=None,
        source=None,
    ):
        if severity not in {"ERROR", "WARNING"}:
            raise ValueError("Validation severity must be ERROR or WARNING")
        self.persisted = False
        record = {
            "RUN_ID": self.run_id,
            "PIPELINE_NAME": C.PIPELINE_NAME,
            "ANIO": self.anio,
            "MES": self.mes,
            "LOGICAL_DATASET": dataset,
            "SOURCE_FILE_NAME": source,
            "VALIDATION_CATEGORY": category,
            "VALIDATION_RULE": rule,
            "VALIDATION_STATUS": "PASS" if affected == 0 else "FAIL" if severity == "ERROR" else "WARNING",
            "SEVERITY": severity,
            "COLUMN_NAME": column,
            "KEY_VALUE": None,
            "AFFECTED_ROWS": int(affected),
            "ERROR_DESCRIPTION": description,
            "SAMPLE_RECORDS_JSON": metrics_to_json(sample or []),
            "VALIDATION_TIMESTAMP_UTC": utc_now(),
        }
        self.records.append(record)

    def add_detail(self, frame, keys, *, dataset, rule, category, source=None, severity="ERROR"):
        """Keep every offending key distributed; only bounded samples reach the driver."""
        values = {
            "RUN_ID": self.run_id,
            "PIPELINE_NAME": C.PIPELINE_NAME,
            "ANIO": self.anio,
            "MES": self.mes,
            "LOGICAL_DATASET": dataset,
            "SOURCE_FILE_NAME": source,
            "VALIDATION_CATEGORY": category + "_DETAIL",
            "VALIDATION_RULE": rule,
            "VALIDATION_STATUS": "FAIL" if severity == "ERROR" else "WARNING",
            "SEVERITY": severity,
            "COLUMN_NAME": "+".join(keys),
        }
        key = F.to_json(F.struct(*[F.col(c) for c in keys]), {"ignoreNullFields": "false"})
        columns = []
        for field in VALIDATION_SCHEMA:
            name = field.name
            if name == "KEY_VALUE":
                expr = key
            elif name == "AFFECTED_ROWS":
                expr = F.col("N")
            elif name == "ERROR_DESCRIPTION":
                expr = F.col("CLASSIFICATION") if "CLASSIFICATION" in frame.columns else F.lit(rule)
            elif name == "SAMPLE_RECORDS_JSON":
                expr = F.concat(F.lit("["), key, F.lit("]"))
            elif name == "VALIDATION_TIMESTAMP_UTC":
                expr = F.lit(utc_now())
            else:
                expr = F.lit(values.get(name))
            columns.append(expr.cast(field.dataType).alias(name))
        self.detail_frames.append(frame.select(*columns))
        self.persisted = False

    @property
    def failed(self):
        return any(r["VALIDATION_STATUS"] == "FAIL" for r in self.records)

    @property
    def error_type(self):
        failed = [r for r in self.records if r["VALIDATION_STATUS"] == "FAIL"]
        if any(r["VALIDATION_CATEGORY"] == "DUPLICATE_PERIOD" for r in failed):
            return ERROR_TYPES["DUPLICATE_PERIOD"]
        if any(r["VALIDATION_CATEGORY"] == "REFERENTIAL" and "MULTIPLICATION" in r["VALIDATION_RULE"] for r in failed):
            return ERROR_TYPES["REFERENTIAL"]
        return ERROR_TYPES.get(failed[0]["VALIDATION_CATEGORY"], "SCHEMA_VALIDATION_ERROR") if failed else None

    def metrics(self):
        return {
            "total_rules": len(self.records),
            "passed_rules": sum(r["VALIDATION_STATUS"] == "PASS" for r in self.records),
            "warning_rules": sum(r["VALIDATION_STATUS"] == "WARNING" for r in self.records),
            "failed_rules": sum(r["VALIDATION_STATUS"] == "FAIL" for r in self.records),
        }

    def dataframe(self):
        frames = [self.spark.createDataFrame(self.records, VALIDATION_SCHEMA)] + self.detail_frames
        return reduce(lambda a, b: a.unionByName(b), frames)

    def failure_summary(self, limit=5):
        failed = [r for r in self.records if r["VALIDATION_STATUS"] == "FAIL"]
        summary = "; ".join(
            f"{r['LOGICAL_DATASET'] or 'BATCH'}.{r['VALIDATION_RULE']} ({r['AFFECTED_ROWS']} affected)"
            for r in failed[:limit]
        )
        if len(failed) > limit:
            summary += f"; +{len(failed) - limit} other failed rules"
        return summary

    def log(self, logger):
        stats = self.metrics()
        logger.event(
            "VALIDATION",
            "FAIL" if self.failed else "WARNING" if stats["warning_rules"] else "PASS",
            RULE="BATCH_VALIDATION_SUMMARY",
            TOTAL_RULES=stats["total_rules"],
            PASSED_RULES=stats["passed_rules"],
            WARNING_RULES=stats["warning_rules"],
            FAILED_RULES=stats["failed_rules"],
            FAILED_RULES_SUMMARY=self.failure_summary() or None,
            FINDINGS_TABLE=C.VALIDATION_RESULTS_TABLE,
        )
        findings = [r for r in self.records if r["VALIDATION_STATUS"] != "PASS"]
        for row in sorted(findings, key=lambda r: r["VALIDATION_STATUS"] != "FAIL"):
            sample = json.loads(row["SAMPLE_RECORDS_JSON"] or "[]")
            if isinstance(sample, list):
                sample = sample[: C.VALIDATION_LOG_SAMPLE_LIMIT]
            logger.event(
                "VALIDATION",
                row["VALIDATION_STATUS"],
                row["LOGICAL_DATASET"],
                row["SOURCE_FILE_NAME"],
                RULE=row["VALIDATION_RULE"],
                AFFECTED_ROWS=row["AFFECTED_ROWS"],
                SEVERITY=row["SEVERITY"],
                COLUMN_NAME=row["COLUMN_NAME"],
                DESCRIPTION=row["ERROR_DESCRIPTION"],
                SAMPLE_RECORDS_JSON=metrics_to_json(sample),
            )


def validate_parameters(anio, mes, force_reprocess=False, *, allow_all=False):
    """Validate job parameters. Loads are monthly only (4.0); ALL is accepted only for read-only QA.

    FORCE_REPROCESS is still parsed for backward compatibility with existing job parameters,
    but a previously loaded period is now always replaced automatically.
    """
    if isinstance(anio, bool) or not re.fullmatch(r"[1-9]\d{3}", str(anio).strip()):
        raise ValidationError("ANIO must be a four-digit integer.", "PERIOD_VALIDATION_ERROR")
    annual = str(mes).strip().upper() == "ALL"
    if annual and not allow_all:
        raise ValidationError(
            "MES=ALL is no longer supported for loads: the fact file FACT_TABLE_YYYYMM.csv contains one month. "
            "Use MES 1–12.",
            "PERIOD_VALIDATION_ERROR",
        )
    if not annual and (
        isinstance(mes, bool) or not re.fullmatch(r"\d{1,2}", str(mes).strip()) or not 1 <= int(mes) <= 12
    ):
        raise ValidationError("MES must be 1–12.", "PERIOD_VALIDATION_ERROR")
    if isinstance(force_reprocess, bool):
        force = force_reprocess
    elif str(force_reprocess).strip().lower() in {"true", "false"}:
        force = str(force_reprocess).strip().lower() == "true"
    else:
        raise ValidationError("FORCE_REPROCESS must be true or false.", "PERIOD_VALIDATION_ERROR")
    return int(anio), "ALL" if annual else int(mes), force


def validate_headers(headers, expected, report, dataset, source):
    normalized = [name.lstrip("\ufeff").strip() if i == 0 else name.strip() for i, name in enumerate(headers)]
    duplicates = sorted({c for c in normalized if normalized.count(c) > 1})
    missing, unexpected = sorted(set(expected) - set(normalized)), sorted(set(normalized) - set(expected))
    report.add(dataset, "EMPTY_HEADER_NAMES", normalized.count(""), category="SCHEMA", source=source)
    report.add(dataset, "DUPLICATE_HEADER_NAMES", len(duplicates), category="SCHEMA", source=source, sample=duplicates)
    report.add(dataset, "MISSING_COLUMNS", len(missing), category="SCHEMA", source=source, sample=missing)
    report.add(dataset, "UNEXPECTED_COLUMNS", len(unexpected), category="SCHEMA", source=source, sample=unexpected)
    valid = not (duplicates or missing or unexpected or "" in normalized)
    report.add(
        dataset,
        "HEADER_ORDER",
        int(valid and normalized != expected),
        category="SCHEMA",
        severity=C.HEADER_ORDER_SEVERITY,
        source=source,
    )
    report.add(
        dataset,
        "HEADER_WHITESPACE",
        sum(a != b for a, b in zip(headers, normalized)),
        category="SCHEMA",
        severity="WARNING",
        source=source,
    )
    return normalized if valid else None


def parse_numeric(value, kind, *, allow_dash=False):
    """Canonical string and status, avoiding lossy double casts for 64-bit IDs."""
    if value is None or str(value).strip().upper() in C.MISSING_VALUES or (allow_dash and str(value).strip() == "-"):
        return None, "MISSING"
    text = str(value).strip()
    if len(text) > 1024 or not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", text):
        return None, "INVALID"
    try:
        number = Decimal(text)
        if kind == "int64":
            if not -(2**63) <= number < 2**63 or number != number.to_integral_value():
                return None, "INVALID"
            return str(int(number)), "VALID"
        number = float(number)
        return (repr(number), "VALID") if math.isfinite(number) else (None, "INVALID")
    except (InvalidOperation, ValueError, OverflowError):
        return None, "INVALID"


def sanitize_source_value(value):
    """Canonical source text; preserve case, accents, punctuation and word boundaries."""
    if value is None:
        return None
    text = unicodedata.normalize("NFC", str(value))
    text = re.sub(r"[\ufeff\u200b\u2060]", "", text)
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def _parse_source_value(value, kind, allow_dash):
    cleaned = sanitize_source_value(value)
    changed = value is not None and cleaned != value
    if cleaned is not None and "\ufffd" in cleaned:
        return None, "INVALID", changed
    if kind != "object":
        parsed, status = parse_numeric(cleaned, kind, allow_dash=allow_dash)
        return parsed, status, changed
    missing = cleaned is None or cleaned.upper() in C.MISSING_VALUES
    return (None, "MISSING", changed) if missing else (cleaned, "VALID", changed)


def _sample(frame, columns):
    cols = list(dict.fromkeys(c for c in columns if c in frame.columns))
    return [row.asDict() for row in frame.select(*cols).limit(C.VALIDATION_SAMPLE_LIMIT).collect()] if cols else []


def validate_and_cast_source(raw, dataset, report, source, cache_frames):
    columns, types, mandatory = C.SOURCE_DEFINITIONS[dataset]
    working = raw
    numeric_columns = [c for c in columns if types[c] != "object"]
    nullable = C.NULLABLE_NUMERIC_COLUMNS.get(dataset, ())
    keys = (
        ["TIME_ID", "ID_STORE", "ID_INTERNO"]
        if dataset == "ECOMMERCE_FACT"
        else ["ID_INTERNO", "UPC", "ID_IMPORT", "ID_STORE"]
    )
    parse_schema = T.StructType(
        [
            T.StructField("value", T.StringType()),
            T.StructField("status", T.StringType()),
            T.StructField("changed", T.BooleanType()),
        ]
    )
    for column in columns:
        kind = types[column]

        def parser(value, expected_kind=kind, allow_dash=column in nullable):
            return _parse_source_value(value, expected_kind, allow_dash)

        working = working.withColumn("_PARSE_" + column, F.udf(parser, parse_schema)(F.col(column)))
    working = working.cache()
    cache_frames.append(working)
    expressions = [
        F.count("*").alias("ROWS"),
        F.sum(F.when(F.col("_CSV_ERROR").isNotNull(), 1).otherwise(0)).alias("CSV"),
    ]
    for column in columns:
        missing = F.col("_PARSE_" + column + ".status") == "MISSING"
        if column in mandatory:
            expressions.append(F.sum(F.when(missing, 1).otherwise(0)).alias("MISSING_" + column))
        invalid = F.col("_PARSE_" + column + ".status") == "INVALID"
        expressions.append(F.sum(F.when(invalid, 1).otherwise(0)).alias("INVALID_" + column))
        expressions.append(
            F.sum(F.when(F.col("_PARSE_" + column + ".changed"), 1).otherwise(0)).alias("CLEANED_" + column)
        )
        if column in nullable:
            missing = F.col("_PARSE_" + column + ".status") == "MISSING"
            expressions.append(F.sum(F.when(missing, 1).otherwise(0)).alias("OPTIONAL_MISSING_" + column))
    stats = working.agg(*expressions).first().asDict()
    report.add(dataset, "EMPTY_SOURCE", int(stats["ROWS"] == 0), category="MANDATORY", source=source)
    report.add(dataset, "CSV_RECORD_SHAPE", stats["CSV"] or 0, category="SCHEMA", source=source)
    bad_types = bool(stats["CSV"])
    for column in columns:
        if column in mandatory:
            n = stats["MISSING_" + column] or 0
            condition = F.col("_PARSE_" + column + ".status") == "MISSING"
            report.add(
                dataset,
                "MANDATORY_" + column,
                n,
                category="MANDATORY",
                column=column,
                source=source,
                sample=_sample(working.where(condition), keys + [column]) if n else None,
            )
        n = stats["INVALID_" + column] or 0
        report.add(
            dataset,
            "TYPE_" + column,
            n,
            category="TYPE",
            column=column,
            source=source,
            description=(
                "Expected valid Unicode text; replacement characters are rejected."
                if types[column] == "object"
                else f"Expected a finite {'integer' if types[column] == 'int64' else 'number'}; malformed values are rejected."
            ),
            sample=_sample(working.where(F.col("_PARSE_" + column + ".status") == "INVALID"), keys + [column])
            if n
            else None,
        )
        bad_types |= bool(n)
        n = stats["CLEANED_" + column] or 0
        cleaned_rows = working.where(F.col("_PARSE_" + column + ".changed")).withColumn(
            "SANITIZED_VALUE", F.col("_PARSE_" + column + ".value")
        )
        report.add(
            dataset,
            "SANITIZED_" + column,
            n,
            category="SANITIZATION",
            severity="WARNING",
            column=column,
            source=source,
            description="Normalized Unicode and whitespace; removed invisible BOM/zero-width markers and replaced control characters with spaces. Case, accents and punctuation are preserved.",
            sample=_sample(cleaned_rows, keys + [column, "SANITIZED_VALUE"]) if n else None,
        )
        if column in nullable:
            n = stats["OPTIONAL_MISSING_" + column] or 0
            report.add(
                dataset,
                "NULLABLE_" + column,
                n,
                category="NULLABLE",
                severity="WARNING",
                column=column,
                source=source,
                description="Accepted missing value or '-' placeholder; stored as NULL, without filling zero or dropping the row.",
                sample=_sample(working.where(F.col("_PARSE_" + column + ".status") == "MISSING"), keys + [column])
                if n
                else None,
            )
    if bad_types:
        return None, stats["ROWS"]
    converted = []
    for column in columns:
        if types[column] == "object":
            expr = F.col("_PARSE_" + column + ".value")
        else:
            expr = F.col("_PARSE_" + column + ".value").cast("long" if types[column] == "int64" else "double")
        converted.append(expr.alias(column))
    typed = working.select(*converted).cache()
    cache_frames.append(typed)
    for column in numeric_columns:
        if types[column] == "int64" and column != "UNIDADES":
            n = typed.where(F.col(column) < 0).count()
            report.add(dataset, "NONNEGATIVE_" + column, n, column=column, source=source)
    if "FACTOR_CONVERSION" in columns:
        # A zero factor means "no factor": store NULL and warn with the affected products.
        zero_factors = typed.where(F.col("FACTOR_CONVERSION") == 0)
        n = zero_factors.count()
        report.add(
            dataset,
            "ZERO_FACTOR_CONVERSION_AS_NULL",
            n,
            category="NULLABLE",
            severity="WARNING",
            column="FACTOR_CONVERSION",
            source=source,
            description="FACTOR_CONVERSION=0 is treated as missing and stored as NULL.",
            sample=_sample(zero_factors, keys + ["FACTOR_CONVERSION"]) if n else None,
        )
        if n:
            typed = typed.withColumn(
                "FACTOR_CONVERSION",
                F.when(F.col("FACTOR_CONVERSION") == 0, F.lit(None).cast("double")).otherwise(
                    F.col("FACTOR_CONVERSION")
                ),
            ).cache()
            cache_frames.append(typed)
        invalid_factors = typed.where(F.col("FACTOR_CONVERSION") < 0)
        n = invalid_factors.count()
        report.add(
            dataset,
            "POSITIVE_FACTOR_CONVERSION",
            n,
            column="FACTOR_CONVERSION",
            source=source,
            description="NULL or 0 (stored as NULL) are allowed; a negative conversion factor is invalid.",
            sample=_sample(invalid_factors, keys + ["FACTOR_CONVERSION"]) if n else None,
        )
    return typed, stats["ROWS"]


def duplicate_groups(frame, keys, all_columns, comparison_columns=None):
    attrs = [c for c in all_columns if c not in keys]
    business = [c for c in (comparison_columns or attrs) if c not in keys]

    def variants(cols):
        return (
            F.countDistinct(F.to_json(F.struct(*[F.col(c) for c in cols]), {"ignoreNullFields": "false"}))
            if cols
            else F.lit(1)
        )

    return (
        frame.groupBy(*keys)
        .agg(
            F.count("*").alias("N"),
            variants(attrs).alias("FULL_VARIANTS"),
            variants(business).alias("BUSINESS_VARIANTS"),
        )
        .where(F.col("N") > 1)
        .withColumn(
            "CLASSIFICATION",
            F.when(F.col("FULL_VARIANTS") == 1, "EXACT_DUPLICATE")
            .when(F.col("BUSINESS_VARIANTS") == 1, "DUPLICATE_KEY_SAME_ATTRIBUTES")
            .otherwise("DUPLICATE_KEY_CONFLICTING_ATTRIBUTES"),
        )
    )


def validate_catalog_duplicates(frame, dataset, report, source=None):
    columns = C.SOURCE_DEFINITIONS[dataset][0]
    key_sets = [["ID_STORE"]] if dataset == "STORE_CATALOG" else [["ID_INTERNO"], ["UPC"], ["ID_IMPORT"]]
    primary_count = 0
    for keys in key_sets:
        detail = duplicate_groups(
            frame, keys, columns, C.PRODUCT_COMPARISON_COLUMNS if dataset != "STORE_CATALOG" else None
        )
        stats = detail.agg(F.count("*").alias("KEYS"), F.sum("N").alias("ROWS")).first()
        rule = "DUPLICATE_" + "_".join(keys)
        report.add(
            dataset,
            rule,
            stats.ROWS or 0,
            category="DUPLICATE",
            severity="ERROR",
            source=source,
            column="+".join(keys),
            sample=_sample(detail, keys + ["N", "CLASSIFICATION"]) if stats.KEYS else None,
        )
        if stats.KEYS:
            report.add_detail(
                detail,
                keys,
                dataset=dataset,
                rule=rule,
                category="DUPLICATE",
                source=source,
                severity="ERROR",
            )
        if len(keys) == 1 and keys[0] in {"ID_STORE", "ID_INTERNO"}:
            primary_count = stats.KEYS
    return primary_count


def cross_catalog_collisions(edp, waters, key):
    left, right = edp.alias("e"), waters.alias("w")
    condition = F.col("e." + key) == F.col("w." + key)
    if "RUN_ID" in edp.columns and "RUN_ID" in waters.columns:
        condition = condition & (F.col("e.RUN_ID") == F.col("w.RUN_ID"))
    same = reduce(
        lambda a, b: a & b, [F.col("e." + c).eqNullSafe(F.col("w." + c)) for c in C.PRODUCT_COMPARISON_COLUMNS]
    )
    return (
        left.join(right, condition, "inner")
        .select(
            F.col("e." + key).alias(key),
            F.when(same, "CROSS_CATALOG_SAME_PRODUCT")
            .otherwise("CROSS_CATALOG_CONFLICTING_PRODUCT")
            .alias("CLASSIFICATION"),
        )
        .groupBy(key, "CLASSIFICATION")
        .agg(F.count("*").alias("N"))
    )


def validate_cross_catalogs(edp, waters, report):
    total = 0
    for key in ["ID_INTERNO", "UPC", "ID_IMPORT"]:
        detail = cross_catalog_collisions(edp, waters, key)
        count = detail.count()
        total += count
        report.add(
            "PRODUCT_CATALOGS",
            "CROSS_CATALOG_" + key,
            count,
            category="CROSS_CATALOG",
            severity=C.CROSS_CATALOG_COLLISION_SEVERITY,
            column=key,
            sample=_sample(detail, [key, "CLASSIFICATION", "N"]) if count else None,
        )
        if count:
            report.add_detail(
                detail,
                [key],
                dataset="PRODUCT_CATALOGS",
                rule="CROSS_CATALOG_" + key,
                category="CROSS_CATALOG",
                severity=C.CROSS_CATALOG_COLLISION_SEVERITY,
            )
    return total


def normalize_bu(frame):
    if "BU" not in frame.columns:
        return (
            frame if "NORMALIZED_BU" in frame.columns else frame.withColumn("NORMALIZED_BU", F.lit(None).cast("string"))
        )
    mapping = F.create_map(*[F.lit(v) for pair in C.BU_NORMALIZATION.items() for v in pair])
    return frame.withColumn("NORMALIZED_BU", mapping[F.upper(F.trim(F.col("BU")))])


def detect_fact_period(frame, anio, mes, report, source=None):
    text = F.col("TIME_ID").cast("string")
    length = F.length(text)
    iso = F.concat(
        F.substring(text, 1, 4),
        F.lit("-"),
        F.substring(text, 5, 2),
        F.lit("-"),
        F.when(length == 6, F.lit("01")).otherwise(F.substring(text, 7, 2)),
    )
    dated = (
        normalize_bu(frame)
        .withColumn("_TIME_TEXT", text)
        .withColumn("_TIME_ISO", F.when(length.isin(6, 8), iso))
        .withColumn("_TIME_DATE", F.expr("try_cast(_TIME_ISO as date)"))
        .withColumn("ANIO", F.year("_TIME_DATE"))
        .withColumn("MES", F.month("_TIME_DATE"))
    )
    lengths = [
        r[0] for r in dated.where(F.col("_TIME_DATE").isNotNull()).select(F.length("_TIME_TEXT")).distinct().collect()
    ]
    invalid = dated.where(F.col("_TIME_DATE").isNull()).count()
    outside = dated.where(F.col("_TIME_DATE").isNotNull() & ~F.coalesce(F.expr(period_predicate(anio, mes)), F.lit(False)))
    wrong_period = outside.count()
    unknown = dated.where(F.col("NORMALIZED_BU").isNull()).count()
    report.add(
        "ECOMMERCE_FACT",
        "TIME_ID_FORMAT",
        invalid,
        category="PERIOD",
        source=source,
        sample=_sample(dated.where(F.col("_TIME_DATE").isNull()), ["TIME_ID"]) if invalid else None,
    )
    report.add("ECOMMERCE_FACT", "CONSISTENT_TIME_ID_FORMAT", int(len(lengths) > 1), category="PERIOD", source=source)
    # 4.0: the monthly file must contain only the requested ANIO/MES; other rows invalidate the batch.
    report.add(
        "ECOMMERCE_FACT",
        "SOURCE_PERIOD_MATCHES_FILE",
        wrong_period,
        category="PERIOD",
        source=source,
        description="Every TIME_ID must belong to the ANIO/MES of FACT_TABLE_YYYYMM.csv.",
        sample=_sample(outside, ["TIME_ID"]) if wrong_period else None,
    )
    report.add(
        "ECOMMERCE_FACT",
        "KNOWN_BU",
        unknown,
        category="REFERENTIAL",
        source=source,
        sample=_sample(dated.where(F.col("NORMALIZED_BU").isNull()), ["ID_INTERNO"]) if unknown else None,
    )
    monthly = period_filter(dated, anio, mes).drop("_TIME_TEXT", "_TIME_ISO", "_TIME_DATE")
    count = monthly.count()
    report.add("ECOMMERCE_FACT", "REQUESTED_PERIOD_EXISTS", int(count == 0), category="PERIOD", source=source)
    bounds = (
        frame.agg(
            F.min("TIME_ID").alias("MIN_TIME_ID"),
            F.max("TIME_ID").alias("MAX_TIME_ID"),
            F.count("*").alias("SOURCE_ANNUAL_ROWS"),
        )
        .first()
        .asDict()
    )
    return monthly, {
        **bounds,
        "LOAD_SCOPE": "YEAR" if mes == "ALL" else "MONTH",
        "REQUESTED_PERIOD_ROWS": count,
        "OTHER_PERIOD_ROWS": bounds["SOURCE_ANNUAL_ROWS"] - count - invalid,
        "INVALID_TIME_ID_ROWS": invalid,
        "UNKNOWN_BU_ROWS": unknown,
        "DETECTED_FORMAT": "YYYYMM" if lengths == [6] else "YYYYMMDD" if lengths == [8] else None,
        "DETECTED_YEARS": [
            r[0] for r in dated.select("ANIO").distinct().where("ANIO IS NOT NULL").orderBy("ANIO").collect()
        ],
        "DETECTED_MONTHS": [
            r[0] for r in dated.select("MES").distinct().where("MES IS NOT NULL").orderBy("MES").collect()
        ],
    }


def validate_fact_duplicates(monthly, report, source=None):
    exact = monthly.groupBy(*C.FACT_EXPECTED_COLUMNS).agg(F.count("*").alias("N")).where(F.col("N") > 1)
    n_exact = exact.agg(F.sum("N")).first()[0] or 0
    report.add(
        "ECOMMERCE_FACT",
        "EXACT_FACT_DUPLICATE",
        n_exact,
        category="DUPLICATE",
        severity=C.FACT_EXACT_DUPLICATE_SEVERITY,
        source=source,
        description=(
            "Rows in groups with identical source values, including every occurrence. "
            "All fact rows are retained without deduplication or aggregation."
        ),
    )
    keys = ["TIME_ID", "ID_STORE", "ID_INTERNO", "NORMALIZED_BU"]
    detail = duplicate_groups(monthly, keys, C.FACT_EXPECTED_COLUMNS + ["NORMALIZED_BU"], ["UNIDADES", "MONTO"])
    detail = detail.withColumn(
        "CLASSIFICATION",
        F.when(F.col("BUSINESS_VARIANTS") > 1, "POTENTIAL_AGGREGATED_DUPLICATE").otherwise(F.col("CLASSIFICATION")),
    )
    n = detail.count()
    report.add(
        "ECOMMERCE_FACT",
        "DUPLICATE_BUSINESS_KEY",
        n,
        category="DUPLICATE",
        severity=C.FACT_BUSINESS_KEY_DUPLICATE_SEVERITY,
        source=source,
        description=(
            "Count of repeated date/store/product/BU key groups, not individual rows. "
            "All fact rows are retained; DUPLICATE_DETAIL records identify each key and its row count."
        ),
    )
    if n:
        report.add_detail(
            detail,
            keys,
            dataset="ECOMMERCE_FACT",
            rule="DUPLICATE_BUSINESS_KEY",
            category="DUPLICATE",
            source=source,
            severity=C.FACT_BUSINESS_KEY_DUPLICATE_SEVERITY,
        )
    return n


def validate_negative_values(monthly, report, source=None):
    stats = monthly.agg(
        F.sum(F.when(F.col("UNIDADES") < 0, 1).otherwise(0)).alias("units"),
        F.sum(F.when(F.col("MONTO") < 0, 1).otherwise(0)).alias("amount"),
    ).first()
    units, amount = stats.units or 0, stats.amount or 0
    report.add(
        "ECOMMERCE_FACT",
        "NEGATIVE_UNITS",
        units,
        category="MANDATORY",
        severity=C.NEGATIVE_UNITS_SEVERITY,
        source=source,
    )
    report.add(
        "ECOMMERCE_FACT",
        "NEGATIVE_AMOUNT",
        amount,
        category="MANDATORY",
        severity=C.NEGATIVE_AMOUNT_SEVERITY,
        source=source,
    )
    return units, amount


def _product_catalog_rows(edp, waters, columns):
    """Use one BU-tagged projection for product lookups and joins."""
    return (
        edp.select(*columns)
        .withColumn("NORMALIZED_BU", F.lit("EDP"))
        .unionByName(waters.select(*columns).withColumn("NORMALIZED_BU", F.lit("WATERS")))
    )


def product_keys(edp, waters):
    return _product_catalog_rows(edp, waters, ["ID_INTERNO"])


def coverage_metrics(fact, edp, waters, stores):
    products = product_keys(edp, waters)
    keys = ["ID_INTERNO", "NORMALIZED_BU"]
    n = fact.count()
    matched_product = fact.join(products, keys, "left_semi").count()
    matched_store = fact.join(stores.select("ID_STORE"), "ID_STORE", "left_semi").count()
    after_product = fact.join(products, keys, "left").count()
    after_store = fact.join(stores.select("ID_STORE"), "ID_STORE", "left").count()
    return {
        "FACT_ROWS": n,
        "MATCHED_PRODUCT_ROWS": matched_product,
        "UNMATCHED_PRODUCT_ROWS": n - matched_product,
        "MATCHED_STORE_ROWS": matched_store,
        "UNMATCHED_STORE_ROWS": n - matched_store,
        "UNKNOWN_BU_ROWS": fact.where(F.col("NORMALIZED_BU").isNull()).count(),
        "ROWS_BEFORE_PRODUCT_JOIN": n,
        "ROWS_AFTER_PRODUCT_JOIN": after_product,
        "ROWS_BEFORE_STORE_JOIN": n,
        "ROWS_AFTER_STORE_JOIN": after_store,
        "PRODUCT_MATCH_PERCENTAGE": 100.0 * matched_product / n if n else 0.0,
        "STORE_MATCH_PERCENTAGE": 100.0 * matched_store / n if n else 0.0,
    }


def validate_references(fact, edp, waters, stores, report, source=None):
    metrics = coverage_metrics(fact, edp, waters, stores)
    for rule in ["UNMATCHED_PRODUCT_ROWS", "UNMATCHED_STORE_ROWS"]:
        report.add("ECOMMERCE_FACT", rule, metrics[rule], category="REFERENTIAL", source=source)
    for rule, missing, keys in [
        (
            "UNMATCHED_PRODUCT_ROWS",
            fact.join(product_keys(edp, waters), ["ID_INTERNO", "NORMALIZED_BU"], "left_anti"),
            ["ID_INTERNO", "NORMALIZED_BU"],
        ),
        ("UNMATCHED_STORE_ROWS", fact.join(stores.select("ID_STORE"), "ID_STORE", "left_anti"), ["ID_STORE"]),
    ]:
        if metrics[rule]:
            report.add_detail(
                missing.groupBy(*keys).agg(F.count("*").alias("N")),
                keys,
                dataset="ECOMMERCE_FACT",
                rule=rule,
                category="REFERENTIAL",
                source=source,
            )
    for kind in ["PRODUCT", "STORE"]:
        report.add(
            "ECOMMERCE_FACT",
            kind + "_JOIN_MULTIPLICATION",
            abs(metrics["ROWS_AFTER_" + kind + "_JOIN"] - metrics["FACT_ROWS"]),
            category="REFERENTIAL",
            source=source,
        )
    return metrics


NEW_FACT_CATALOG_MISMATCH_MESSAGE = (
    "The new catalogs do not match the new fact table: products in the monthly fact file are missing "
    "from the new EDP/WATERS catalogs."
)
HISTORICAL_FACT_CATALOG_MISMATCH_MESSAGE = (
    "The new catalogs do not match the historical fact table data: products already loaded in "
    "previous periods are missing from the new EDP/WATERS catalogs."
)


def new_fact_catalog_mismatch(report):
    """True when any product/BU referential rule of the new fact failed against the new catalogs."""
    return any(
        r["VALIDATION_STATUS"] == "FAIL"
        and r["LOGICAL_DATASET"] == "ECOMMERCE_FACT"
        and r["VALIDATION_RULE"] in {"BU_DERIVATION_PRODUCT_EXISTS", "KNOWN_BU", "UNMATCHED_PRODUCT_ROWS"}
        for r in report.records
    )


def validate_historical_references(historical, edp, waters, report, anio, mes):
    """Check every already-loaded fact row outside ANIO/MES against the NEW product catalogs.

    The new catalogs replace the active ones, so historical sales must still find their
    ID_INTERNO + NORMALIZED_BU in them. The requested period is excluded because it is replaced.
    """
    keys = ["ID_INTERNO", "NORMALIZED_BU"]
    previous = historical.where(~F.coalesce(F.expr(period_predicate(anio, mes)), F.lit(False)))
    missing = previous.join(product_keys(edp, waters), keys, "left_anti")
    unmatched = missing.count()
    report.add(
        "ECOMMERCE_FACT",
        "HISTORICAL_UNMATCHED_PRODUCT_ROWS",
        unmatched,
        category="REFERENTIAL",
        source=C.FACT_CURATED_TABLE,
        description=HISTORICAL_FACT_CATALOG_MISMATCH_MESSAGE if unmatched else None,
    )
    if unmatched:
        report.add_detail(
            missing.groupBy(*keys, "ANIO", "MES").agg(F.count("*").alias("N")),
            keys + ["ANIO", "MES"],
            dataset="ECOMMERCE_FACT",
            rule="HISTORICAL_UNMATCHED_PRODUCT_ROWS",
            category="REFERENTIAL",
            source=C.FACT_CURATED_TABLE,
        )
    return unmatched


def enrich_fact(monthly, edp, waters, stores):
    product_cols = [c for c in C.EDP_EXPECTED_COLUMNS if c != "ID_INTERNO"]
    products = _product_catalog_rows(edp, waters, C.PRODUCT_COLUMNS)
    p = products.select("ID_INTERNO", "NORMALIZED_BU", *[F.col(c).alias("PRODUCT_" + c) for c in product_cols])
    s = stores.select("ID_STORE", *[F.col(c).alias("STORE_" + c) for c in C.STORE_EXPECTED_COLUMNS if c != "ID_STORE"])
    return monthly.join(p, ["ID_INTERNO", "NORMALIZED_BU"], "left").join(s, "ID_STORE", "left")


def add_operational_metadata(frame, metadata, anio, mes, catalog_bu=None, timestamp=None):
    values = {
        "RUN_ID": metadata["RUN_ID"],
        "LOGICAL_DATASET": metadata["LOGICAL_DATASET"],
        "SOURCE_FILE_NAME": metadata["ORIGINAL_FILE_NAME"],
        "SOURCE_FILE_PATH": metadata["SOURCE_PATH"],
        "SOURCE_FILE_FINGERPRINT": metadata["FILE_FINGERPRINT"],
        "SOURCE_FILE_YEAR": metadata["FILE_YEAR"],
        "LOAD_TIMESTAMP_UTC": timestamp or utc_now(),
        "ANIO": anio,
        "MES": None if mes == "ALL" else mes,
    }
    if mes == "ALL" and "MES" in frame.columns:
        del values["MES"]  # Fact rows keep their actual TIME_ID-derived month.
    if catalog_bu:
        values["CATALOG_BU"] = catalog_bu
    for key, value in values.items():
        kind = (
            "int"
            if key in {"ANIO", "MES", "SOURCE_FILE_YEAR"}
            else "timestamp"
            if key == "LOAD_TIMESTAMP_UTC"
            else "string"
        )
        frame = frame.withColumn(key, F.lit(value).cast(kind))
    return frame


def period_bounds(anio, mes):
    if mes == "ALL":
        return dt.date(anio, 1, 1), dt.date(anio, 12, 31)
    return dt.date(anio, mes, 1), dt.date(anio, mes, calendar.monthrange(anio, mes)[1])


def period_predicate(anio, mes, spaced=False):
    eq = " = " if spaced else "="
    year = f"ANIO{eq}{int(anio)}"
    return year if mes == "ALL" else f"{year} AND MES{eq}{int(mes)}"


def period_filter(frame, anio, mes):
    predicate = F.col("ANIO") == anio
    if mes != "ALL":
        predicate = predicate & (F.col("MES") == mes)
    return frame.where(predicate)


def apply_qa_filters(frame, run_id=None, logical_dataset=None, bu=None, id_interno=None, id_store=None):
    for column, value in [
        ("RUN_ID", run_id),
        ("LOGICAL_DATASET", logical_dataset),
        ("NORMALIZED_BU", bu),
        ("ID_INTERNO", id_interno),
        ("ID_STORE", id_store),
    ]:
        if value is not None and column in frame.columns:
            frame = frame.where(F.col(column) == value)
    return frame


def qa_catalog_duplicate_detail(edp, waters, stores):
    frames = []
    for dataset, frame, keys in [
        ("EDP_CATALOG", edp, ["ID_INTERNO", "UPC", "ID_IMPORT"]),
        ("WATERS_CATALOG", waters, ["ID_INTERNO", "UPC", "ID_IMPORT"]),
        ("STORE_CATALOG", stores, ["ID_STORE"]),
    ]:
        key_sets = [[k] for k in keys]
        for key_set in key_sets:
            key_set = (["RUN_ID"] if "RUN_ID" in frame.columns else []) + key_set
            grouped = duplicate_groups(frame, key_set, C.SOURCE_DEFINITIONS[dataset][0])
            frames.append(
                grouped.select(
                    F.lit(dataset).alias("LOGICAL_DATASET"),
                    F.lit("+".join(key_set)).alias("KEY_COLUMN"),
                    F.to_json(F.struct(*key_set)).alias("KEY_VALUE"),
                    "N",
                    "CLASSIFICATION",
                )
            )
    return reduce(lambda a, b: a.unionByName(b), frames)


def qa_cross_catalog_collisions(edp, waters):
    return reduce(
        lambda a, b: a.unionByName(b),
        [
            cross_catalog_collisions(edp, waters, key).select(
                F.lit(key).alias("KEY_COLUMN"), F.col(key).cast("string").alias("KEY_VALUE"), "CLASSIFICATION", "N"
            )
            for key in ["ID_INTERNO", "UPC", "ID_IMPORT"]
        ],
    )


def star_fact(frame):
    """Project the Snowflake fact grain; descriptions belong to dimensions."""
    columns = C.FACT_EXPECTED_COLUMNS + ["NORMALIZED_BU", "ANIO", "MES"] + C.FACT_OPERATIONAL_COLUMNS
    if not set(columns).issubset(frame.columns):
        raise PipelineError("The star fact is missing required source or audit columns.", "SNOWFLAKE_LOAD_ERROR")
    return frame.select(*columns)


def versioned_coverage_metrics(fact, edp, waters, stores):
    """Join each fact to its validated catalog snapshot, including historical runs."""
    products = _product_catalog_rows(edp, waters, ["RUN_ID", "ID_INTERNO"])
    product_keys = ["RUN_ID", "ID_INTERNO", "NORMALIZED_BU"]
    store_keys = ["RUN_ID", "ID_STORE"]
    n = fact.count()
    after_product = fact.join(products, product_keys, "left")
    after_store = after_product.join(stores.select(*store_keys), store_keys, "left")
    unmatched_product = fact.join(products, product_keys, "left_anti").count()
    unmatched_store = fact.join(stores.select(*store_keys), store_keys, "left_anti").count()
    return {
        "FACT_ROWS": n,
        "MATCHED_PRODUCT_ROWS": n - unmatched_product,
        "MATCHED_STORE_ROWS": n - unmatched_store,
        "PRODUCT_MATCH_PERCENTAGE": 100.0 * (n - unmatched_product) / n if n else 0.0,
        "STORE_MATCH_PERCENTAGE": 100.0 * (n - unmatched_store) / n if n else 0.0,
        "ROWS_AFTER_PRODUCT_JOIN": after_product.count(),
        "ROWS_AFTER_STORE_JOIN": after_store.count(),
        "UNMATCHED_PRODUCT_ROWS": unmatched_product,
        "UNMATCHED_STORE_ROWS": unmatched_store,
        "UNKNOWN_BU_ROWS": fact.where(
            F.col("NORMALIZED_BU").isNull() | ~F.col("NORMALIZED_BU").isin("EDP", "WATERS")
        ).count(),
    }


def join_star_fact(fact, edp, waters, stores):
    """Return sales with product/store attributes from the same validated run.

    Keep unmatched and multiplying joins visible for QA; never deduplicate them.
    """
    attributes = [c for c in C.PRODUCT_COLUMNS if c != "ID_INTERNO"]
    products = (
        _product_catalog_rows(edp, waters, ["RUN_ID", *C.PRODUCT_COLUMNS])
        .select("RUN_ID", "ID_INTERNO", "NORMALIZED_BU", *[F.col(c).alias("PRODUCT_" + c) for c in attributes])
        .withColumn("PRODUCT_MATCHED", F.lit(True))
    )
    store_attributes = [c for c in C.STORE_EXPECTED_COLUMNS if c != "ID_STORE"]
    store_rows = stores.select(
        "RUN_ID", "ID_STORE", *[F.col(c).alias("STORE_" + c) for c in store_attributes]
    ).withColumn("STORE_MATCHED", F.lit(True))
    return (
        fact.join(products, ["RUN_ID", "ID_INTERNO", "NORMALIZED_BU"], "left")
        .join(store_rows, ["RUN_ID", "ID_STORE"], "left")
        .fillna(False, subset=["PRODUCT_MATCHED", "STORE_MATCHED"])
    )


def qa_sales_summary(joined_data):
    """Net sales by actual month and versioned chain/brand; retain all-null totals."""
    return (
        joined_data.select(
            "ANIO",
            "MES",
            F.col("STORE_CADENA").alias("CADENA"),
            F.col("PRODUCT_MARCA").alias("MARCA"),
            "UNIDADES",
            "MONTO",
        )
        .groupBy("ANIO", "MES", "CADENA", "MARCA")
        .agg(
            F.sum(F.col("UNIDADES").cast("double")).alias("UNIDADES"),
            F.sum(F.col("MONTO").cast("decimal(38,6)")).alias("VENTAS"),
        )
        .orderBy("ANIO", "MES", "CADENA", "MARCA")
    )


def infer_fact_bu(frame, edp, waters, report, source=None):
    """Classify the five-column fact by catalog membership, without expanding facts."""
    memberships = product_keys(edp, waters).withColumnRenamed("NORMALIZED_BU", "_CATALOG_BU")
    lookup = memberships.groupBy("ID_INTERNO").agg(
        F.countDistinct("_CATALOG_BU").alias("_BU_COUNT"), F.min("_CATALOG_BU").alias("_INFERRED_BU")
    )
    joined = frame.drop("BU").join(lookup, "ID_INTERNO", "left")
    unmatched = joined.where(F.col("_BU_COUNT").isNull()).count()
    ambiguous = joined.where(F.col("_BU_COUNT") > 1).count()
    derived = joined.where(F.col("_BU_COUNT") == 1).count()
    report.add(
        "ECOMMERCE_FACT",
        "BU_DERIVATION_PRODUCT_EXISTS",
        unmatched,
        category="REFERENTIAL",
        source=source,
        sample=_sample(joined.where(F.col("_BU_COUNT").isNull()), ["ID_INTERNO"]) if unmatched else None,
    )
    report.add(
        "ECOMMERCE_FACT",
        "BU_DERIVATION_UNAMBIGUOUS",
        ambiguous,
        category="REFERENTIAL",
        source=source,
        sample=_sample(joined.where(F.col("_BU_COUNT") > 1), ["ID_INTERNO"]) if ambiguous else None,
    )
    result = joined.withColumn("NORMALIZED_BU", F.when(F.col("_BU_COUNT") == 1, F.col("_INFERRED_BU"))).drop(
        "_BU_COUNT", "_INFERRED_BU"
    )
    return result.select(*C.FACT_EXPECTED_COLUMNS, "NORMALIZED_BU"), {
        "method": "ID_INTERNO_CATALOG_MEMBERSHIP",
        "derived_rows": derived,
        "unmatched_rows": unmatched,
        "ambiguous_rows": ambiguous,
    }
