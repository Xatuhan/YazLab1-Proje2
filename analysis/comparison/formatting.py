"""Türkçe sayı yazımı ve Markdown tablosu."""
from __future__ import annotations

import math


def tr_num(value: float | None, digits: int = 2) -> str:
    """Türkçe ondalık virgülle sayı (Markdown ve grafik için; CSV'de nokta kalır)."""
    if value is None or math.isnan(value):
        return "yok"
    text = f"{value:,.{digits}f}"  # 1,234.5 → Türkçe yazımla 1.234,5
    return text.replace(",", "\0").replace(".", ",").replace("\0", ".")


def tr_pct(value: float | None) -> str:
    if value is None or math.isnan(value):
        return "yok"
    sign = "+" if value > 0 else ("\u2212" if value < 0 else "")
    return f"{sign}%{tr_num(abs(value), 1)}"  # Türkçede yüzde işareti sayının önünde


def md_table(headers: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def md_warnings(warnings: list[str]) -> list[str]:
    """Uyarı varsa başlığıyla birlikte satırları; yoksa boş liste."""
    if not warnings:
        return []
    return ["", "**Uyarılar:**", ""] + [f"- {w}" for w in warnings]
