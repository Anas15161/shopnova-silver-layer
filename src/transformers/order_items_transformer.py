"""Transformer implementation for the Order Items dataset."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from src.transformers.base import BaseTransformer


class OrderItemsTransformer(BaseTransformer):
    """Encapsulates business rules, deduplication, and enrichment for Order Items."""

    def transform(self, df: DataFrame) -> DataFrame:
        # 1. Null handling sur clés obligatoires
        cleaned = df.filter(
            F.col("order_item_id").isNotNull()
            & F.col("order_id").isNotNull()
            & F.col("product_id").isNotNull()
        )

        # 2. Trim des chaînes
        cleaned = self.trim_all_strings(cleaned)

        # 3. Déduplication par PK order_item_id (attention : la clé Kafka est order_id)
        deduped = self.deduplicate_by_lsn(
            cleaned, primary_key="order_item_id", lsn_col="_source_lsn"
        )

        # 4. Validation métier (sauf soft deletes)
        valid = deduped.filter(
            (F.col("is_deleted") == True)  # noqa: E712
            | ((F.col("quantity") > 0) & (F.col("unit_price") > 0) & (F.col("line_total") >= 0))
        )

        # 5. Enrichissement : date de partitionnement
        enriched = valid.withColumn("created_date", F.to_date(F.col("created_at")))

        return enriched
