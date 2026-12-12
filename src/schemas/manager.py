"""Schema management engine: mapping, casting, validation, and CDC enrichment."""

from pathlib import Path
from typing import Dict, List, Optional, Union
import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, TimestampType
from src.schemas.models import TableSchemaConfig
from src.schemas.type_converter import parse_spark_type


class SchemaValidationError(ValueError):
    """Raised when an incoming dataset fails schema contract requirements."""

    pass


class SchemaManager:
    """Loads declarative YAML contracts and validates/transforms PySpark DataFrames."""

    def __init__(self, schemas_dir: Optional[Union[str, Path]] = None):
        if schemas_dir is None:
            self.schemas_dir = Path(__file__).resolve().parent.parent.parent / "configs" / "schemas"
        else:
            self.schemas_dir = Path(schemas_dir)

    def load_schema(self, table_name_or_file: str) -> TableSchemaConfig:
        """Loads a TableSchemaConfig from a YAML file name or table identifier."""
        filename = (
            table_name_or_file
            if table_name_or_file.endswith(".yaml")
            else f"{table_name_or_file}.yaml"
        )
        file_path = self.schemas_dir / filename

        if not file_path.exists():
            raise FileNotFoundError(f"Fichier de schema introuvable: {file_path}")

        with open(file_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)

        return TableSchemaConfig(**data)

    def _path_exists(self, df: DataFrame, path: str) -> bool:
        """Checks whether a flat or dot-delimited nested path exists in df.schema."""
        parts = path.split(".")
        current_schema = df.schema
        for part in parts:
            if not isinstance(current_schema, StructType):
                return False
            matched = next((f for f in current_schema.fields if f.name == part), None)
            if matched is None:
                return False
            current_schema = matched.dataType
        return True

    def _resolve_source_column(self, df: DataFrame, candidates: List[str]) -> Optional[str]:
        """Finds the first candidate column or nested path existing in the DataFrame."""
        for candidate in candidates:
            if self._path_exists(df, candidate):
                return candidate
        return None

    def _build_raw_expr(
        self, df: DataFrame, candidates: List[str], op_col: Optional[str]
    ) -> Optional[Column]:
        """Builds a CDC-aware expression selecting before on delete and after otherwise."""
        existing = [c for c in candidates if self._path_exists(df, c)]
        if not existing:
            return None

        after_path = next((c for c in existing if ".after." in c or c.startswith("after.")), None)
        before_path = next(
            (c for c in existing if ".before." in c or c.startswith("before.")), None
        )

        if op_col and after_path and before_path:
            return F.when(F.col(op_col) == "d", F.col(before_path)).otherwise(F.col(after_path))
        if after_path and before_path:
            return F.coalesce(F.col(after_path), F.col(before_path))
        return F.col(existing[0])

    def validate_and_transform(self, df: DataFrame, schema_config: TableSchemaConfig) -> DataFrame:
        """Validates incoming DataFrame against schema contract and transforms to Silver schema."""
        missing_mandatory = []
        col_exprs: Dict[str, Column] = {}

        cdc_cfg = schema_config.cdc_metadata
        op_col = None
        if cdc_cfg and cdc_cfg.enabled and self._path_exists(df, cdc_cfg.op_field):
            op_col = cdc_cfg.op_field
        elif self._path_exists(df, "payload.op"):
            op_col = "payload.op"

        # 1. Resolve domain columns
        for col_def in schema_config.columns:
            target_name = col_def.name
            target_type = parse_spark_type(col_def.type)

            candidates = list(col_def.source_fields)
            if target_name not in candidates:
                candidates.append(target_name)

            raw_col = self._build_raw_expr(df, candidates, op_col)

            if raw_col is None:
                if col_def.required:
                    missing_mandatory.append(f"{target_name} (candidats cherches: {candidates})")
                else:
                    col_exprs[target_name] = F.lit(None).cast(target_type)
            else:
                if isinstance(target_type, TimestampType):
                    col_exprs[target_name] = F.coalesce(
                        F.to_timestamp(raw_col),
                        F.to_timestamp(raw_col, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
                        F.to_timestamp(raw_col, "yyyy-MM-dd HH:mm:ss"),
                    ).cast(target_type)
                else:
                    col_exprs[target_name] = raw_col.cast(target_type)

        if missing_mandatory:
            raise SchemaValidationError(
                f"Contrat de schema viole pour '{schema_config.table_name}'. "
                f"Colonnes obligatoires manquantes: {', '.join(missing_mandatory)}"
            )

        # 2. Build full canonical projection list
        projected_cols = [col_exprs[c.name].alias(c.name) for c in schema_config.columns]

        # 3. Add CDC metadata from raw df
        if cdc_cfg and cdc_cfg.enabled:
            if op_col:
                projected_cols.append((F.col(op_col) == "d").alias("is_deleted"))
                projected_cols.append(F.col(op_col).cast("string").alias("_last_op"))
            else:
                projected_cols.append(F.lit(False).alias("is_deleted"))
                projected_cols.append(F.lit("r").alias("_last_op"))

            # _source_lsn
            lsn_path = self._resolve_source_column(
                df,
                [
                    cdc_cfg.lsn_field,
                    "source_lsn",
                    "payload.source.lsn",
                    "source.lsn",
                    "lsn",
                    "_source_lsn",
                ],
            )
            if lsn_path:
                projected_cols.append(F.col(lsn_path).cast("bigint").alias("_source_lsn"))
            else:
                projected_cols.append(F.lit(0).cast("bigint").alias("_source_lsn"))

            # _event_id (at-least-once deduplication key from Bronze envelope)
            event_id_path = self._resolve_source_column(df, ["event_id", "_event_id"])
            if event_id_path:
                projected_cols.append(F.col(event_id_path).cast("string").alias("_event_id"))

            # _kafka_offset (deterministic tie-breaker for identical LSNs)
            offset_path = self._resolve_source_column(df, ["kafka_offset", "_kafka_offset"])
            if offset_path:
                projected_cols.append(F.col(offset_path).cast("bigint").alias("_kafka_offset"))

            # _source_ts (PostgreSQL commit timestamp)
            ts_path = self._resolve_source_column(
                df, [cdc_cfg.ts_ms_field, "source_ts_ms", "payload.source.ts_ms", "ts_ms"]
            )
            if ts_path:
                projected_cols.append(
                    F.timestamp_millis(F.col(ts_path).cast("bigint")).alias("_source_ts")
                )

        # 4. Add ingestion audit timestamp
        ingested_path = self._resolve_source_column(df, ["ingested_at", "_ingested_at"])
        if ingested_path:
            projected_cols.append(F.to_timestamp(F.col(ingested_path)).alias("_ingested_at"))
        else:
            projected_cols.append(F.current_timestamp().alias("_ingested_at"))

        return df.select(*projected_cols)
