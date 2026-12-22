"""Çıktı klasörü: CSV, metin ve grafik dosyalarını yazar, yazılanların adını tutar."""
from __future__ import annotations

import csv
import math
from pathlib import Path

from .charts import ModeBarChart


class OutputFolder:
    def __init__(self, path: Path) -> None:
        path.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.written: list[str] = []

    def write_csv(self, name: str, rows: list[dict]) -> None:
        with self._file(name).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows({key: self._cell(value) for key, value in row.items()} for row in rows)

    def write_text(self, name: str, text: str) -> None:
        self._file(name).write_text(text, encoding="utf-8")

    def write_chart(self, name: str, chart: ModeBarChart) -> None:
        chart.save(self._file(name))

    def _file(self, name: str) -> Path:
        self.written.append(name)
        return self.path / name

    @staticmethod
    def _cell(value: object) -> object:
        return "" if isinstance(value, float) and math.isnan(value) else value
