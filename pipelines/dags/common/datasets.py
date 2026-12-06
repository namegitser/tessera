"""Asset URIs in one place (Airflow 3 renamed Datasets to Assets; P06 deep dive §7)."""

from airflow.sdk import Asset

NAV_SIGNED_OFF = Asset("iceberg://tessera/accounting/nav/signed_off")
# Outlets of the vendor DAGs (P06 "Airflow configuration objects"): lineage of the dependency
# today, a possible trigger later.
VENDOR_PRICES_US = Asset("iceberg://tessera/bronze/vendor_prices_us")
VENDOR_PRICES_IN = Asset("iceberg://tessera/bronze/vendor_prices_in")
VENDOR_RATES = Asset("iceberg://tessera/bronze/vendor_rates")
VENDOR_CORP_ACTIONS = Asset("iceberg://tessera/bronze/vendor_corp_actions")
