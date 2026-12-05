# D1/D2 — initial implementation

Common DATA-02P baseline a71c704136389d3bd37254744a753da6906e3357.
Initial dev generator for 20 assets, 30 days, 14,400 nominal hourly telemetry events, 1,800 asset shifts, 180 production rows (90 per process). Independent SHA-256-derived random streams, fixed UTC shift reference and logical digest. Values are illustrative, not validated industrial distributions. Production, shifts and telemetry are not yet reconciled with each other or maintenance and costs.

Contract gap proposal is deliberately separate from the seven active draft JSONs: Q must approve the full schema and update shared inventory tests. No source contract freeze. Tests under tests/sources are authored, not part of inherited CI selection. D3 four actual source adapters, source-specific change ordering, C2 batches, anomaly manifest and remaining generators are pending. No generated dataset committed. Run python -m pytest tests/sources -q after installing dev requirements.
