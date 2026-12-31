"""BankSentinel API ingestion package.

Plain-Python ingestion only: HTTP fetch -> land raw pages in a Unity Catalog
Volume -> verified manifest. Never runs inside the SDP pipeline.
Each source module (fdic_financials, fred_macro, treasury_yields, fdic_failures)
implements its own contract under docs/source-contracts/.
"""
