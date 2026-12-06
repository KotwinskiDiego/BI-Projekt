from __future__ import annotations

from dataclasses import dataclass


@dataclass
class ApiDataset:
    dataset_id: str
    endpoint: str


API_DATASETS: list[ApiDataset] = [
    ApiDataset("snapshot", "/v1/snapshot"),
    ApiDataset("interest-rates", "/v1/series/interest-rate"),
    ApiDataset("cpi-monthly", "/v1/series/cpi?type=monthly&limit=600"),
    ApiDataset("cpi-yearly", "/v1/series/cpi?type=yearly"),
    ApiDataset("fx-table", "/v1/series/fx"),
    ApiDataset("public-debt", "/v1/public-debt"),
]
