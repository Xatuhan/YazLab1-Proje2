"""ClickHouse erişimi: numaralı SQL dosyası ve salt okunur HTTP istemcisi."""
from __future__ import annotations

import base64
import csv
import io
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from pathlib import Path

from .errors import ComparisonError


class SqlFile:
    """"-- [n]" başlıklarıyla bölünmüş SQL dosyası; her bölüm tek sorgudur."""

    _HEADER = re.compile(r"^-- \[(\d+)\]")

    def __init__(self, path: Path) -> None:
        self._path = path

    def queries(self) -> dict[int, str]:
        sections: dict[int, list[str]] = {}
        lines: list[str] | None = None
        for line in self._path.read_text(encoding="utf-8").splitlines():
            if header := self._HEADER.match(line):
                lines = sections[int(header.group(1))] = []
            if lines is not None:
                lines.append(line)
        return {number: self._single_query(number, body) for number, body in sections.items()}

    def _single_query(self, number: int, lines: list[str]) -> str:
        text = "\n".join(lines).strip().removesuffix(";")
        if any(";" in line for line in text.splitlines() if not line.lstrip().startswith("--")):
            raise ComparisonError(f"{self._path}: [{number}] bölümünde birden fazla sorgu var")
        return text


class ClickHouseClient:
    """Sorguyu ClickHouse HTTP arayüzüne gönderir. Değerler parametre olarak gider, SQL'e yazılmaz."""

    TIMEOUT_S = 60

    def __init__(self, url: str, database: str, user: str, password: str) -> None:
        if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
            raise ComparisonError("CLICKHOUSE_URL http ya da https olmalı")
        self._url = url
        self._database = database
        # Kimlik başlıkta gider; adrese (ve böylece günlüklere) yazılmaz.
        self._headers = {
            "Authorization": "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode(),
            "Content-Type": "text/plain; charset=utf-8",
        }

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> ClickHouseClient:
        password = env.get("CLICKHOUSE_RO_PASSWORD")
        if not password:
            raise ComparisonError("CLICKHOUSE_RO_PASSWORD tanımlı değil (.env: CLICKHOUSE_GRAFANA_PASSWORD)")
        return cls(env.get("CLICKHOUSE_URL", "http://clickhouse:8123"), env.get("CLICKHOUSE_DB", "traffic"),
                   env.get("CLICKHOUSE_RO_USER", "grafana_ro"), password)

    def query(self, sql: str, params: Mapping[str, str]) -> list[dict[str, str]]:
        try:
            with urllib.request.urlopen(self._request(sql, params), timeout=self.TIMEOUT_S) as response:
                body = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            lines = exc.read().decode("utf-8", "replace").strip().splitlines()
            detail = lines[0][:300] if lines else exc.reason
            raise ComparisonError(f"ClickHouse sorgusu başarısız ({exc.code}): {detail}") from None
        except urllib.error.URLError as exc:
            raise ComparisonError(f"ClickHouse'a bağlanılamadı ({self._url}): {exc.reason}. ClickHouse açık mı? "
                                  "Yalnız trafik tabloları için --sistem-yok.") from None
        return list(csv.DictReader(io.StringIO(body)))

    def _request(self, sql: str, params: Mapping[str, str]) -> urllib.request.Request:
        query = {"database": self._database, "default_format": "CSVWithNames",
                 **{f"param_{key}": value for key, value in params.items()}}
        return urllib.request.Request(f"{self._url.rstrip('/')}/?{urllib.parse.urlencode(query)}",
                                      data=sql.encode("utf-8"), method="POST", headers=self._headers)
