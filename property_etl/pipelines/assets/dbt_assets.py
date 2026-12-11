"""SILVER & GOLD layer assets: every dbt model / snapshot / seed becomes an asset.

The dbt source `bronze.raw_listings` maps to the Dagster asset key
["bronze", "raw_listings"] (default translator: [source_name, table_name]),
so lineage is: crawl files -> raw_listings -> silver -> gold.
"""

from typing import Any, Mapping

from dagster import AssetExecutionContext
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings, DbtCliResource, dbt_assets

from property_etl.config import constant as C
from property_etl.pipelines.resources import dbt_project


class LayeredDbtTranslator(DagsterDbtTranslator):
    """Group dbt assets by medallion layer = first folder under models/."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        resource_type = dbt_resource_props.get("resource_type")
        if resource_type == "seed":
            return C.DAGSTER_GROUP_SILVER  # reference data used by silver/gold
        if resource_type == "snapshot":
            return C.DAGSTER_GROUP_SILVER
        for layer in (C.LAYER_SILVER, C.LAYER_GOLD):
            if layer in fqn:
                return layer
        return super().get_group_name(dbt_resource_props)


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=LayeredDbtTranslator(
        settings=DagsterDbtTranslatorSettings(enable_asset_checks=True)
    ),
)
def dbt_medallion_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """`dbt build` = seed + run + snapshot + test, only for the selected assets."""
    yield from dbt.cli(["build"], context=context).stream()
