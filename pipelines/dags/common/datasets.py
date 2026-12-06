"""Asset URIs in one place (Airflow 3 renamed Datasets to Assets; P06 deep dive §7)."""

from airflow.sdk import Asset

NAV_SIGNED_OFF = Asset("iceberg://tessera/accounting/nav/signed_off")
