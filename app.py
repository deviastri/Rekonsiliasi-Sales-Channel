"""Rekonsiliasi Sales Channel — engine data Polars.

Run: streamlit run B2B_Revisi.py
Python 3.10+ with polars, fastexcel, requests, pyarrow and streamlit.

No Pandas/NumPy conversion or Python row UDF is used in the data pipeline.
Calamine (fastexcel) decodes Excel; Arrow is only the Streamlit display bridge.
Tiket Terjual uses only Cabang and Pelabuhan for origins. Lintasan is
excluded before origin propagation, amount extraction and subtotal selection.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from datetime import date, datetime, time, timedelta, timezone
from time import perf_counter
from typing import Any

import polars as pl
import requests
import streamlit as st


ENGINE_VERSION = "polars-v6-cabang-pelabuhan"
WIB = timezone(timedelta(hours=7))
MERCHANT_OPTIONS = [
    "ALFAMART", "BIMASAKTI", "REDBUS MERCHANT", "BANK BNI 46", "BANK_BJB", "INDOMARET","DARMAWISATA INDONESIA","SHOPEE MERCHANT","ORB-BRIMO
",
]
DEFAULT_PORTS = [
    "MERAK", "BAKAUHENI", "KETAPANG", "GILIMANUK", "CIWANDAN", "PANJANG", "WIKA BETON",
]
PORT_ALIASES = {
    "MERAK": ["MERAK"], "BAKAUHENI": ["BAKAUHENI"],
    "KETAPANG": ["KETAPANG"], "GILIMANUK": ["GILIMANUK"],
    "CIWANDAN": ["CIWANDAN"], "PANJANG": ["PANJANG"],
    "WIKA BETON": ["WIKA BETON", "WIKA", "WIKA_BETON"],
}
SUMMARY_BP_DATE_COL = "CETAK BOARDING PASS"
SUMMARY_NTG_DATE_COL = "PEMESANAN"
SUMMARY_AMOUNT_COL = "TARIF"
SUMMARY_PORT_COL = "ASAL"
SUMMARY_PAYMENT_COL = "PEMBAYARAN"
INVOICE_NTG_DATE_COL = "TANGGAL INVOICE"
INVOICE_AMOUNT_COL = "HARGA (Rp.)"
INVOICE_PORT_COL = "KEBERANGKATAN"
INVOICE_STATUS_COL = "STATUS"
INVOICE_PAID_STATUS = "DIBAYAR"
TICKET_SOLD_PORT_CANDIDATES = ["CABANG", "PELABUHAN"]
# Field names are anchored to a cell. Do not accept ASAL, PELABUHAN TUJUAN,
# free-text descriptions or file names as origins for Tiket Terjual.
SOLD_ROW_START = r"(?:^|\|)\s*(?:\d+\s*[.)-]\s*)?(?:NAMA\s+)?"
SOLD_ROUTE_ROW = SOLD_ROW_START + r"LINTASAN\b"
SOLD_ROUTE_TAIL = r"(?:^|\s+|\|\s*)(?:\d+\s*[.)-]\s*)?(?:NAMA\s+)?LINTASAN\b.*$"
SOLD_ORIGIN_FIELD = (
    SOLD_ROW_START + r"(?:CABANG|PELABUHAN)\b(?:\s*\(ASAL\)|\s+ASAL\b)?"
    r"[\s|:：=\-]*([^|]*)"
)
SOLD_PORT_NAMES = {alias: port for port, aliases in PORT_ALIASES.items() for alias in aliases}
SOLD_PORT_RE = r"\b(?:" + "|".join(map(re.escape, sorted(SOLD_PORT_NAMES, key=len, reverse=True))) + r")\b"
SOLD_SUBTOTAL = r"SUB TOTAL|SUBTOTAL|TOTAL JUMLAH"
TICKET_SOLD_AMOUNT_CANDIDATES = [
    "SUB TOTAL", "SUBTOTAL", "TOTAL JUMLAH", "GRAND TOTAL", "TOTAL", "NOMINAL", "AMOUNT", "JUMLAH",
]
NUMERIC_COLUMNS = [
    "Nominal Tiket Terjual", "Nominal Penambahan", "Nominal Pengurangan",
    "Nominal Naik Turun Golongan", "Nominal Pinbuk",
]
MONTHS = {
    "JANUARY": "01", "JAN": "01", "FEBRUARY": "02", "FEB": "02",
    "MARCH": "03", "MAR": "03", "APRIL": "04", "APR": "04", "MAY": "05",
    "JUNE": "06", "JUN": "06", "JULY": "07", "JUL": "07",
    "AUGUST": "08", "AUG": "08", "SEPTEMBER": "09", "SEP": "09",
    "OCTOBER": "10", "OCT": "10", "NOVEMBER": "11", "NOV": "11",
    "DECEMBER": "12", "DEC": "12",
}
INDONESIAN_MONTHS = {
    1: "Januari", 2: "Februari", 3: "Maret", 4: "April", 5: "Mei", 6: "Juni",
    7: "Juli", 8: "Agustus", 9: "September", 10: "Oktober", 11: "November", 12: "Desember",
}
DATETIME_DTYPE = pl.Datetime("us")
PORT_KEY = "__PORT__"
AMOUNT_KEY = "__AMOUNT__"
MERCHANT_KEY = "__MERCHANT__"
MERCHANT_COLUMNS = ["MERCHANT", "NAMA MERCHANT", "SALES CHANNEL"]
META_COLUMNS = ["__FILE__", "__SOURCE__", MERCHANT_KEY]
SYNC_KEYS = [
    "Sales Channel", "Pelabuhan (ASAL)", "Bulan", "Tahun",
    "Tanggal Naik Turun Golongan", "Tanggal Penambahan dan Pengurang",
]


# Scalar helpers are used for headers, file names and UI metadata only.
def normalize_text(value: Any) -> str:
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value).strip().upper())


def normalize_header(value: Any) -> str:
    return normalize_text(str(value).replace("_", " ")) if value is not None else ""


def require_column(columns: list[str], column_name: str) -> str | None:
    target = normalize_header(column_name)
    return next((c for c in columns if normalize_header(c) == target), None)


def detect_column(columns: list[str], candidates: list[str]) -> str | None:
    normalized = [normalize_header(c) for c in columns]
    for exact in (True, False):
        for candidate in candidates:
            target = normalize_header(candidate)
            for col, norm in zip(columns, normalized):
                if (norm == target) if exact else (target in norm):
                    return col
    return None


# All expressions below are evaluated natively by Polars, not once per Python row.
def text_expr(expr: pl.Expr) -> pl.Expr:
    return (expr.cast(pl.String, strict=False).fill_null("").str.strip_chars()
            .str.to_uppercase().str.replace_all(r"\s+", " "))


def port_expr(expr: pl.Expr) -> pl.Expr:
    text = text_expr(expr)
    result = pl.lit(None, dtype=pl.String)
    # Preserve the priority and substring aliases from the original application.
    for port, aliases in reversed(list(PORT_ALIASES.items())):
        matches = pl.any_horizontal([text.str.contains(a, literal=True) for a in aliases])
        result = pl.when(matches).then(pl.lit(port)).otherwise(result)
    return result


def number_expr(expr: pl.Expr, dtype: pl.DataType = pl.String) -> pl.Expr:
    """Compatibility parser: a single dot is a decimal, as in the original.

    Numeric Excel cells are not locale-formatted strings. Text '1.234' remains
    1.234, not 1234; changing that rule needs a separate business-format decision.
    """
    if dtype.is_numeric():
        value = expr.cast(pl.Float64, strict=False)
    else:
        text = expr.cast(pl.String, strict=False).str.replace_all(r"[^\d,.\-]", "")
        dots = text.str.count_matches(r"\.")
        commas = text.str.count_matches(",")
        both = (dots > 0) & (commas > 0)
        value = (
            pl.when(both & text.str.contains(r",[^.]*$"))
            .then(text.str.replace_all(".", "", literal=True).str.replace_all(",", ".", literal=True))
            .when(both).then(text.str.replace_all(",", "", literal=True))
            .when(dots > 1).then(text.str.replace_all(".", "", literal=True))
            .when(commas > 1).then(text.str.replace_all(",", "", literal=True))
            .when((commas == 1) & (dots == 0) & text.str.contains(r",\d{1,2}$"))
            .then(text.str.replace_all(",", ".", literal=True))
            .when((commas == 1) & (dots == 0))
            .then(text.str.replace_all(",", "", literal=True))
            .otherwise(text).cast(pl.Float64, strict=False)
        )
    return pl.when(value.is_finite()).then(value).otherwise(pl.lit(None, dtype=pl.Float64))


def datetime_expr(expr: pl.Expr, dtype: pl.DataType = pl.String, date_order: str = "MDY") -> pl.Expr:
    """ISO and English month names; explicit order for numeric day/month dates.

    MDY is the original Pandas default. ISO dates never use that option.
    Mixed supported formats are parsed per value rather than discarded based on
    the first row's format. Unsupported formats remain null and are reported.
    """
    if dtype == pl.Date:
        return expr.cast(DATETIME_DTYPE)
    if isinstance(dtype, pl.Datetime):
        if dtype.time_zone:
            return expr.dt.convert_time_zone("Asia/Jakarta").dt.replace_time_zone(None).cast(DATETIME_DTYPE)
        return expr.cast(DATETIME_DTYPE)
    if date_order not in {"MDY", "DMY"}:
        raise ValueError("Urutan tanggal harus MDY atau DMY.")
    text = (expr.cast(pl.String, strict=False).str.strip_chars()
            .str.replace_all(r"\s+", " ").str.replace(r"(\d)[Tt](\d)", "${1} ${2}")
            .str.replace_all("/", "-", literal=True))
    month_names = "|".join(sorted(MONTHS, key=len, reverse=True))
    named = text.str.extract(
        rf"(?i)\b(\d{{1,2}} (?:{month_names}) \d{{4}}(?:\s+\d{{1,2}}:\d{{2}}(?::\d{{2}})?)?)\b", 1)
    numeric_format = "%m-%d-%Y" if date_order == "MDY" else "%d-%m-%Y"
    # Chrono's %B handles both full and abbreviated English month names natively.
    # Avoid rebuilding year/month/day strings and repeating a large regex tree.
    variants = [(text, "%Y-%m-%d"), (text, numeric_format), (named, "%d %B %Y")]
    return pl.coalesce([
        value.str.strptime(DATETIME_DTYPE, prefix + suffix, strict=False, cache=True)
        for value, prefix in variants for suffix in (" %H:%M:%S%.f", " %H:%M", "")
    ])


def _csv_separator(payload: bytes) -> str:
    sample = payload[:65536].decode("utf-8-sig", errors="replace")
    try:
        return csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except csv.Error:
        first = next((line for line in sample.splitlines() if line.strip()), "")
        return max((",", ";", "\t", "|"), key=first.count)


def read_first_sheet_bytes(name: str, payload: bytes, *, kind: str = "") -> tuple[pl.DataFrame, str]:
    """Decode once; preserve physical row/column coordinates for merchant B8."""
    if name.lower().endswith((".xlsx", ".xls", ".xlsm")):
        raw = pl.read_excel(
            payload, sheet_id=1, engine="calamine", has_header=False,
            read_options={"dtypes": "string", "skip_rows": 0},
            drop_empty_rows=False, drop_empty_cols=False, raise_if_empty=False,
        )
    elif name.lower().endswith(".csv"):
        raw = pl.read_csv(
            io.BytesIO(payload), separator=_csv_separator(payload), has_header=False,
            infer_schema=False, encoding="utf8", raise_if_empty=False,
        )
    else:
        raise ValueError(f"{name}: format file tidak didukung.")
    if raw.is_empty():
        raise ValueError(f"{name}: sheet pertama kosong.")
    b8 = normalize_text(raw.item(7, 1)) if raw.height >= 8 and raw.width >= 2 else ""
    headers = [normalize_header(v) or f"UNNAMED: {i}" for i, v in enumerate(raw.row(0))]
    start = 1
    if kind == "sold":
        # B8 is a physical coordinate. Never use a route that happens to occupy B8.
        if b8 and re.search(SOLD_ROUTE_ROW, " | ".join(map(normalize_text, raw.row(7)))):
            b8 = ""
        first = " | ".join(headers)
        if (re.search(SOLD_ROUTE_ROW, first) or re.search(SOLD_ORIGIN_FIELD, first)) and not (
            detect_column(headers, MERCHANT_COLUMNS) or detect_column(headers, TICKET_SOLD_AMOUNT_CANDIDATES)
        ):
            # A report may begin directly with a label, not a table header.
            headers = [f"UNNAMED: {i}" for i in range(raw.width)]
            start = 0
    if len(set(headers)) != len(headers):
        raise ValueError(f"{name}: terdapat nama kolom duplikat setelah normalisasi.")
    df = raw.slice(start).rename(dict(zip(raw.columns, headers)))
    if df.height:
        keep = [c for c, n in zip(df.columns, df.null_count().row(0)) if n < df.height]
        df = df.select(keep)
        if df.width:
            df = df.filter(pl.any_horizontal(pl.all().is_not_null()))
    if df.is_empty() or not df.width:
        raise ValueError(f"{name}: sheet pertama tidak memiliki baris data.")
    source_id = f"{name}|{hashlib.sha256(payload).hexdigest()}"
    return df.with_columns(pl.lit(name).alias("__FILE__"), pl.lit(source_id).alias("__SOURCE__")), b8


def read_uploaded_file_first_sheet(uploaded_file: Any) -> pl.DataFrame:
    return read_first_sheet_bytes(uploaded_file.name, uploaded_file.getvalue())[0]


def prepare_merchant_rows(df: pl.DataFrame, kind: str, b8: str = "") -> pl.DataFrame:
    """Keep a normalized merchant per row; B8 is only for legacy sold reports."""
    columns = _sold_columns(df) if kind == "sold" else [c for c in df.columns if c not in META_COLUMNS]
    col = detect_column(columns, MERCHANT_COLUMNS)
    if col is None:
        if kind == "sold" and normalize_text(b8) not in MERCHANT_OPTIONS and columns:
            # An inserted Lintasan can shift the Merchant label from row 8.
            # Accept only one unambiguous, explicitly labelled, known merchant.
            labels = text_expr(pl.concat_str([pl.col(c).cast(pl.String).fill_null("") for c in columns],
                                             separator=" | "))
            labeled = (df.select(labels.alias("row")).filter(~pl.col("row").str.contains(SOLD_ROUTE_ROW))
                       .select(pl.col("row").str.extract(
                           SOLD_ROW_START + r"(?:MERCHANT|SALES CHANNEL)\b[\s|:：=\-]*([^|]+)", 1
                       ).str.strip_chars().alias("name"))
                       .filter(pl.col("name").is_in(MERCHANT_OPTIONS)).get_column("name").unique())
            if len(labeled) == 1:
                b8 = labeled.item()
            elif len(labeled) > 1:
                raise ValueError("Tiket Terjual memuat beberapa merchant tanpa kolom Merchant.")
        if kind != "sold" or not normalize_text(b8) or normalize_text(b8) == "TIDAK DITEMUKAN":
            raise ValueError("Kolom MERCHANT / NAMA MERCHANT / SALES CHANNEL tidak ditemukan "
                             "(Tiket Terjual perlu nama merchant di B8 atau baris berlabel Merchant).")
        work = df.with_columns(pl.lit(normalize_text(b8)).alias(MERCHANT_KEY))
    else:
        # Remove the source label so digits in BANK BNI 46 cannot become a report amount.
        work = df.with_columns(text_expr(pl.col(col)).alias(MERCHANT_KEY)).drop(col)
    work = work.filter(~pl.col(MERCHANT_KEY).is_in(["", "TIDAK DITEMUKAN"]))
    if work.is_empty():
        raise ValueError("Tidak ada baris dengan Merchant yang terisi.")
    return work


def select_merchant_bundle(bundle: dict, selected_merchant: str) -> dict:
    """Filter every calculation/audit input by exact normalized merchant name."""
    selected = normalize_text(selected_merchant)
    counts = {kind: values.get(selected, 0) for kind, values in bundle["merchant_counts"].items()}
    if not any(counts.values()):
        raise ValueError(f"Tidak ada data Merchant {selected} pada file unggahan.")
    filtered = {kind: bundle[kind].filter(pl.col(MERCHANT_KEY) == selected)
                for kind in ("sold", "summary", "invoice", "audit")}
    filtered["sold"] = filtered["sold"].drop(MERCHANT_KEY)
    filtered["audit"] = filtered["audit"].drop(MERCHANT_KEY)
    return {**bundle, **filtered, "selected_merchant": selected, "selected_counts": counts}


def _required_columns(df: pl.DataFrame, required: list[str], kind: str) -> list[str]:
    resolved = [require_column(df.columns, c) for c in required]
    missing = [c for c, actual in zip(required, resolved) if actual is None]
    if missing:
        raise ValueError(f"{kind}: kolom wajib tidak ditemukan: {', '.join(missing)}")
    return resolved


def prepare_summary(df: pl.DataFrame, date_order: str = "MDY") -> pl.DataFrame:
    bp, order, amount, port, payment = _required_columns(df, [
        SUMMARY_BP_DATE_COL, SUMMARY_NTG_DATE_COL, SUMMARY_AMOUNT_COL,
        SUMMARY_PORT_COL, SUMMARY_PAYMENT_COL,
    ], "Tiket Summary")
    return df.lazy().select(
        *[pl.col(c) for c in META_COLUMNS if c in df.columns],
        port_expr(pl.col(port)).alias(PORT_KEY),
        number_expr(pl.col(amount), df.schema[amount]).alias(AMOUNT_KEY),
        datetime_expr(pl.col(bp), df.schema[bp], date_order).alias("__BP_DT__"),
        datetime_expr(pl.col(order), df.schema[order], date_order).alias("__ORDER_DT__"),
        datetime_expr(pl.col(payment), df.schema[payment], date_order).alias("__PAY_DT__"),
        (text_expr(pl.col(bp)) != "").alias("__HAS_BP__"),
        (text_expr(pl.col(order)) != "").alias("__HAS_ORDER__"),
        (text_expr(pl.col(payment)) != "").alias("__HAS_PAY__"),
    ).collect()


def prepare_invoice(df: pl.DataFrame, date_order: str = "MDY") -> pl.DataFrame:
    dt, amount, port, status = _required_columns(df, [
        INVOICE_NTG_DATE_COL, INVOICE_AMOUNT_COL, INVOICE_PORT_COL, INVOICE_STATUS_COL,
    ], "Invoice")
    return df.lazy().select(
        *[pl.col(c) for c in META_COLUMNS if c in df.columns],
        port_expr(pl.col(port)).alias(PORT_KEY),
        number_expr(pl.col(amount), df.schema[amount]).alias(AMOUNT_KEY),
        text_expr(pl.col(status)).alias("__STATUS__"),
        datetime_expr(pl.col(dt), df.schema[dt], date_order).alias("__INVOICE_DT__"),
        (text_expr(pl.col(dt)) != "").alias("__HAS_INVOICE_DT__"),
    ).collect()


def _base_amount() -> pl.DataFrame:
    return pl.DataFrame({PORT_KEY: DEFAULT_PORTS}).with_columns(pl.lit(0.0).alias(AMOUNT_KEY))


def _complete_amount(grouped: pl.DataFrame) -> pl.DataFrame:
    return (pl.DataFrame({PORT_KEY: DEFAULT_PORTS}).join(grouped, on=PORT_KEY, how="left")
            .with_columns(pl.col(AMOUNT_KEY).fill_null(0.0)))


def _sold_columns(df: pl.DataFrame) -> list[str]:
    return [c for c in df.columns if c not in META_COLUMNS and c != "__ROW_TEXT__"
            and normalize_header(c) not in {"ASAL", "TUJUAN", "PELABUHAN TUJUAN"}
            and not re.search(r"\bLINTASAN\b", normalize_header(c))]


def _sold_rows(df: pl.DataFrame) -> pl.DataFrame:
    """Remove route fields before any origin, nominal or subtotal is inferred."""
    columns = _sold_columns(df)
    if not columns:
        return df.clear().with_columns(pl.lit("", dtype=pl.String).alias("__ROW_TEXT__"))
    content = pl.concat_str([pl.col(c).cast(pl.String).fill_null("") for c in columns], separator=" | ")
    text = pl.col("__ROW_TEXT__")
    # In a combined header such as "Cabang: X | Lintasan: X - Y", preserve
    # only the labelled origin before the route. Drop standalone Lintasan rows.
    prefix = text.str.replace(SOLD_ROUTE_TAIL, "")
    return (df.with_columns(text_expr(content).alias("__ROW_TEXT__"))
            .filter(~text.str.contains(SOLD_ROUTE_ROW) | prefix.str.contains(SOLD_ORIGIN_FIELD))
            .with_columns(pl.when(text.str.contains(SOLD_ORIGIN_FIELD)).then(prefix)
                          .otherwise(text).alias("__ROW_TEXT__")))


def _sold_port(expr: pl.Expr) -> pl.Expr:
    """Resolve one distinct known port in the Cabang/Pelabuhan value only."""
    names = (text_expr(expr).str.extract_all(SOLD_PORT_RE)
             .list.eval(pl.element().replace(SOLD_PORT_NAMES)).list.unique())
    return pl.when(names.list.len() == 1).then(names.list.first()).otherwise(None)


def _sold_port_columns(columns: list[str]) -> list[str]:
    # If both columns are present, retain Cabang first and allow Pelabuhan per row.
    headers = {c: normalize_header(c).rstrip(" :：") for c in columns}
    return [c for field in TICKET_SOLD_PORT_CANDIDATES for c, name in headers.items()
            if re.fullmatch(rf"(?:NAMA )?{field}(?: ASAL| ?\(ASAL\))?", name)]


def _sold_structured_candidates(rows: pl.DataFrame, origins: list[str], amount: str) -> pl.DataFrame:
    """Keep the original last-row rule and restrict subtotal detection to data cells."""
    return rows.with_row_index("__ROW_INDEX__").select(
        "__SOURCE__", "__ROW_INDEX__",
        pl.coalesce([_sold_port(pl.col(c)) for c in origins]).alias(PORT_KEY),
        number_expr(pl.col(amount), rows.schema[amount]).alias(AMOUNT_KEY),
        pl.col("__ROW_TEXT__").str.contains(SOLD_SUBTOTAL).cast(pl.UInt8).alias("__PRIORITY__"),
    )


def _sold_report_candidates(rows: pl.DataFrame) -> pl.DataFrame:
    text = pl.col("__ROW_TEXT__")
    field = text.str.extract(SOLD_ORIGIN_FIELD, 1).str.strip_chars()
    # A destination label is not a new origin. An unrecognized new origin, however,
    # must end the previous block so its subtotal cannot leak to the previous port.
    field = pl.when(field.str.contains(r"^(?:TUJUAN|TIBA|KEDATANGAN)\b")).then(None).otherwise(field)
    return (rows.lazy().with_row_index("__ROW_INDEX__")
            .with_columns(field.alias("__ORIGIN_FIELD__"))
            .with_columns(pl.col("__ORIGIN_FIELD__").forward_fill().over("__SOURCE__").alias("__ORIGIN__"))
            .with_columns(
                pl.when(text.str.contains("SUB TOTAL|SUBTOTAL")).then(3)
                .when(text.str.contains("TOTAL JUMLAH")).then(2)
                .when(pl.col("__ORIGIN_FIELD__").is_not_null()).then(1)
                .otherwise(0).alias("__PRIORITY__"))
            .filter(pl.col("__PRIORITY__") > 0)
            .select(
                "__SOURCE__", "__ROW_INDEX__", "__PRIORITY__",
                _sold_port(pl.col("__ORIGIN__")).alias(PORT_KEY),
                number_expr(text.str.extract_all(r"-?\d[\d.,]*").list.last()).alias(AMOUNT_KEY),
            ).collect())


def _sold_amounts(rows: pl.DataFrame, layout: str = "auto") -> tuple[pl.DataFrame, int]:
    """Return per-port amounts and the number of amounts lacking a usable origin."""
    if rows.is_empty():
        return _base_amount(), 0
    if "__SOURCE__" not in rows.columns:
        rows = rows.with_columns(pl.lit("single").alias("__SOURCE__"))
    columns = _sold_columns(rows)
    origins = _sold_port_columns(columns)
    amount = detect_column(columns, TICKET_SOLD_AMOUNT_CANDIDATES)
    structured = bool(origins and amount) and layout != "report"
    if structured:
        work = _sold_structured_candidates(rows, origins, amount)
    elif layout == "structured":
        return _base_amount(), 0
    else:
        work = _sold_report_candidates(rows)
        if work.is_empty() and amount and not origins:
            # A table with only ASAL or LINTASAN has no permitted origin.
            missing = rows.select(number_expr(pl.col(amount), rows.schema[amount]).is_not_null().sum()).item()
            return _base_amount(), missing

    work = work.filter(pl.col(AMOUNT_KEY).is_not_null())
    missing = work.get_column(PORT_KEY).null_count()
    work = work.filter(pl.col(PORT_KEY).is_not_null())
    if work.is_empty():
        return _base_amount(), missing
    if structured:
        work = work.filter(pl.col("__PRIORITY__") == pl.col("__PRIORITY__").max().over("__SOURCE__"))
    grouped = (work.lazy().sort(["__SOURCE__", PORT_KEY, "__PRIORITY__", "__ROW_INDEX__"],
                                descending=[False, False, True, True])
               .group_by(["__SOURCE__", PORT_KEY]).agg(pl.col(AMOUNT_KEY).first())
               .group_by(PORT_KEY).agg(pl.col(AMOUNT_KEY).sum()).collect())
    return _complete_amount(grouped), missing


def aggregate_ticket_sold_structured(df: pl.DataFrame) -> pl.DataFrame:
    return _sold_amounts(_sold_rows(df), "structured")[0]


def aggregate_ticket_sold_report_style(df: pl.DataFrame) -> pl.DataFrame:
    return _sold_amounts(_sold_rows(df), "report")[0]


def aggregate_ticket_sold(df: pl.DataFrame) -> pl.DataFrame:
    return _sold_amounts(_sold_rows(df))[0]


def _window(target: date) -> tuple[datetime, datetime]:
    # Inclusive 00:00:00–07:59:59, unchanged from the uploaded application.
    return datetime.combine(target, time()), datetime.combine(target, time(7, 59, 59))


def summary_statistics(prepared: pl.DataFrame, addition: date, deduction: date,
                       ntg_start: date, ntg_end: date) -> pl.DataFrame:
    bp = pl.col("__BP_DT__")
    in_ntg = (pl.col("__ORDER_DT__").dt.date().is_between(ntg_start, ntg_end, closed="both")
              & pl.col("__PAY_DT__").is_not_null())
    return (prepared.lazy()
            .filter(pl.col(PORT_KEY).is_not_null() & pl.col(AMOUNT_KEY).is_not_null())
            .group_by(PORT_KEY).agg(
                pl.col(AMOUNT_KEY).filter(bp.is_between(*_window(addition), closed="both"))
                .sum().alias("Nominal Penambahan"),
                pl.col(AMOUNT_KEY).filter(bp.is_between(*_window(deduction), closed="both"))
                .sum().alias("Nominal Pengurangan"),
                pl.col(AMOUNT_KEY).filter(in_ntg).sum().alias("Nominal Tiket Summary"),
                pl.col(AMOUNT_KEY).filter(in_ntg).len().cast(pl.Int64).alias("Jumlah Baris Tiket Summary"),
                pl.col("__ORDER_DT__").filter(in_ntg).min().alias("Tanggal Summary Min"),
                pl.col("__ORDER_DT__").filter(in_ntg).max().alias("Tanggal Summary Max"),
            ).collect())


def invoice_statistics(prepared: pl.DataFrame, ntg_start: date, ntg_end: date) -> pl.DataFrame:
    return (prepared.lazy().filter(
        pl.col(PORT_KEY).is_not_null() & pl.col(AMOUNT_KEY).is_not_null()
        & (pl.col("__STATUS__") == INVOICE_PAID_STATUS)
        & pl.col("__INVOICE_DT__").dt.date().is_between(ntg_start, ntg_end, closed="both")
    ).group_by(PORT_KEY).agg(
        pl.col(AMOUNT_KEY).sum().alias("Nominal Invoice"),
        pl.len().cast(pl.Int64).alias("Jumlah Baris Invoice"),
        pl.col("__INVOICE_DT__").min().alias("Tanggal Invoice Min"),
        pl.col("__INVOICE_DT__").max().alias("Tanggal Invoice Max"),
    ).collect())


def append_total_row(df: pl.DataFrame, label_col: str, numeric_columns: list[str]) -> pl.DataFrame:
    expressions = []
    for col, dtype in df.schema.items():
        if col == label_col:
            expression = pl.lit("TOTAL")
        elif col in numeric_columns:
            expression = pl.col(col).sum()
        else:
            expression = pl.lit("" if dtype == pl.String else None, dtype=dtype)
        expressions.append(expression.alias(col))
    return pl.concat([df, df.select(expressions)], how="vertical")


def _assemble_results(sold: pl.DataFrame, summary: pl.DataFrame, invoice: pl.DataFrame,
                      sales_channel: str, bulan: str, tahun: str,
                      addition_label: str, ntg_label: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    joined = (pl.DataFrame({PORT_KEY: DEFAULT_PORTS})
              .join(sold.rename({AMOUNT_KEY: "Nominal Tiket Terjual"}), on=PORT_KEY, how="left")
              .join(summary, on=PORT_KEY, how="left").join(invoice, on=PORT_KEY, how="left"))
    numeric = ["Nominal Tiket Terjual", "Nominal Penambahan", "Nominal Pengurangan",
               "Nominal Invoice", "Nominal Tiket Summary", "Jumlah Baris Invoice", "Jumlah Baris Tiket Summary"]
    joined = joined.with_columns(pl.col(numeric).fill_null(0)).with_columns(
        (pl.col("Nominal Invoice") - pl.col("Nominal Tiket Summary")).alias("Nominal Naik Turun Golongan")
    ).with_columns(
        (pl.col("Nominal Tiket Terjual") + pl.col("Nominal Penambahan")
         - pl.col("Nominal Pengurangan") + pl.col("Nominal Naik Turun Golongan")).alias("Nominal Pinbuk")
    )
    result = joined.select(
        pl.lit(sales_channel).alias("Sales Channel"), pl.col(PORT_KEY).alias("Pelabuhan (ASAL)"),
        pl.lit(bulan).alias("Bulan"), pl.lit(tahun).alias("Tahun"),
        pl.lit(addition_label).alias("Tanggal Penambahan dan Pengurang"),
        pl.lit(ntg_label).alias("Tanggal Naik Turun Golongan"),
        *[pl.col(c) for c in NUMERIC_COLUMNS], pl.lit("").alias("Nomor SPM"),
    )
    inspection = joined.select(
        pl.col(PORT_KEY).alias("Pelabuhan"), "Nominal Invoice", "Jumlah Baris Invoice",
        "Tanggal Invoice Min", "Tanggal Invoice Max", "Nominal Tiket Summary",
        "Jumlah Baris Tiket Summary", "Tanggal Summary Min", "Tanggal Summary Max",
        pl.col("Nominal Naik Turun Golongan").alias("Selisih NTG"),
    )
    return (append_total_row(result, "Pelabuhan (ASAL)", NUMERIC_COLUMNS),
            append_total_row(inspection, "Pelabuhan", ["Nominal Invoice", "Nominal Tiket Summary", "Selisih NTG",
                                                       "Jumlah Baris Invoice", "Jumlah Baris Tiket Summary"]))


def build_reconciliation(ticket_sold_df: pl.DataFrame, ticket_summary_df: pl.DataFrame,
                         invoice_df: pl.DataFrame, addition_date: date, deduction_date: date,
                         ntg_start_date: date, ntg_end_date: date, sales_channel: str,
                         bulan_str: str, tahun_str: str, tanggal_penambahan_str: str,
                         tanggal_ntg_str: str, *, prepared: bool = False,
                         date_order: str = "MDY") -> tuple[pl.DataFrame, pl.DataFrame]:
    if ntg_start_date > ntg_end_date or addition_date > deduction_date:
        raise ValueError("Tanggal awal tidak boleh melewati tanggal akhir.")
    summary = ticket_summary_df if prepared else prepare_summary(ticket_summary_df, date_order)
    invoice = invoice_df if prepared else prepare_invoice(invoice_df, date_order)
    sold = ticket_sold_df if prepared else aggregate_ticket_sold(ticket_sold_df)
    return _assemble_results(
        sold, summary_statistics(summary, addition_date, deduction_date, ntg_start_date, ntg_end_date),
        invoice_statistics(invoice, ntg_start_date, ntg_end_date),
        sales_channel, bulan_str, tahun_str, tanggal_penambahan_str, tanggal_ntg_str,
    )


def empty_tables(sales_channel: str, bulan: str, tahun: str,
                 addition_label: str, ntg_label: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    summary = pl.DataFrame(schema={
        PORT_KEY: pl.String, "Nominal Penambahan": pl.Float64, "Nominal Pengurangan": pl.Float64,
        "Nominal Tiket Summary": pl.Float64, "Jumlah Baris Tiket Summary": pl.Int64,
        "Tanggal Summary Min": DATETIME_DTYPE, "Tanggal Summary Max": DATETIME_DTYPE,
    })
    invoice = pl.DataFrame(schema={
        PORT_KEY: pl.String, "Nominal Invoice": pl.Float64, "Jumlah Baris Invoice": pl.Int64,
        "Tanggal Invoice Min": DATETIME_DTYPE, "Tanggal Invoice Max": DATETIME_DTYPE,
    })
    return _assemble_results(_base_amount(), summary, invoice, sales_channel, bulan, tahun, addition_label, ntg_label)


def format_currency_columns(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    expressions = []
    for col in columns:
        if col not in df.columns:
            continue
        value = pl.col(col).cast(pl.Float64).round(0).cast(pl.Int64, strict=False)
        digits = (value.abs().cast(pl.String).str.reverse().str.replace_all(r"(\d{3})", "${1}.")
                  .str.strip_chars_end(".").str.reverse())
        formatted = pl.concat_str([pl.when(value < 0).then(pl.lit("-")).otherwise(pl.lit("")), digits])
        expressions.append(formatted.fill_null("").alias(col))
    return df.with_columns(expressions)


def format_datetime_columns(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    return df.with_columns([pl.col(c).dt.strftime("%Y-%m-%d %H:%M:%S").fill_null("").alias(c)
                            for c in columns if c in df.columns])


def normalize_date_range_input(value: Any) -> tuple[date, date] | None:
    if isinstance(value, date):
        return value, value
    if isinstance(value, (tuple, list)) and len(value) == 2 and all(isinstance(v, date) for v in value):
        return value[0], value[1]
    return None


def format_date_range_to_string(start: date, end: date) -> str:
    return start.isoformat() if start == end else f"{start.isoformat()} - {end.isoformat()}"


def payload_for_google_sheets(df: pl.DataFrame, token: str, target_sheet_name: str,
                             sync_mode: str = "overwrite", key_columns: list[str] | None = None) -> dict:
    expressions = []
    for col, dtype in df.schema.items():
        if dtype.is_float():
            expressions.append(pl.when(pl.col(col).is_finite()).then(pl.col(col)).otherwise(None).alias(col))
        elif dtype.is_temporal():
            expressions.append(pl.col(col).cast(pl.String).alias(col))
    clean = df.with_columns(expressions)
    # Conversion is only at the small JSON output boundary (7 port rows).
    return {"token": token, "sheet_name": target_sheet_name, "mode": sync_mode,
            "key_columns": key_columns or [], "data": [clean.columns] + [list(row) for row in clean.rows()]}


def push_to_google_sheets(df: pl.DataFrame, target_sheet_name: str,
                         sync_mode: str = "overwrite", key_columns: list[str] | None = None) -> tuple[bool, str]:
    try:
        secrets = st.secrets["google_sheets_sync_sales_channel"]
        payload = payload_for_google_sheets(df, secrets["token"], target_sheet_name, sync_mode, key_columns)
        response = requests.post(
            secrets["apps_script_url"], data=json.dumps(payload, allow_nan=False),
            headers={"Content-Type": "application/json"}, timeout=(10, 60),
        )
        if response.status_code != 200:
            return False, f"Server Error: HTTP {response.status_code}"
        body = response.json()
        return body.get("status") == "success", str(body.get("message", "Tidak ada pesan dari server."))
    except requests.Timeout:
        return False, "Batas waktu sync terlampaui. Periksa Google Sheets sebelum mencoba ulang."
    except Exception as exc:
        return False, f"Sync gagal ({type(exc).__name__}). Periksa koneksi, secrets, dan respons Apps Script."


def _audit_frame(df: pl.DataFrame, kind: str) -> dict:
    known = pl.col(PORT_KEY).is_not_null()
    conditions = (
        [("__BP_DT__", "__HAS_BP__"), ("__ORDER_DT__", "__HAS_ORDER__"), ("__PAY_DT__", "__HAS_PAY__")]
        if kind == "summary" else [("__INVOICE_DT__", "__HAS_INVOICE_DT__")]
    )
    invalid_dates = pl.any_horizontal([pl.col(dt).is_null() & pl.col(has) for dt, has in conditions])
    return df.select(
        pl.len().alias("Baris"), (~known).sum().alias("Pelabuhan tidak dikenal"),
        (known & pl.col(AMOUNT_KEY).is_null()).sum().alias("Nominal gagal"),
        (known & invalid_dates).sum().alias("Tanggal gagal"),
    ).row(0, named=True)


class SourceValidationError(ValueError):
    """Retain detected merchant labels so an invalid batch can still be inspected."""

    def __init__(self, message: str, merchants: dict[str, list[str]], invalid_kinds: set[str], mismatch: bool = False):
        super().__init__(message)
        self.merchants = merchants
        self.invalid_kinds = invalid_kinds
        self.mismatch = mismatch


def load_pipeline(sources: dict[str, list[tuple[str, bytes]]], date_order: str,
                  cache: dict | None = None) -> dict:
    """Cache is per Streamlit session; never a shared/global transaction cache.

    Raw parsed strings are released after projection; only required typed columns
    and the small sold aggregates per merchant are retained. Changing the selected
    merchant filters this cache without reopening files. File bytes are not copied to disk.
    """
    cache = cache if cache is not None else {}
    fingerprint = tuple((kind, name, hashlib.sha256(data).hexdigest())
                        for kind in ("sold", "summary", "invoice") for name, data in sources.get(kind, []))
    signature = (ENGINE_VERSION, date_order, fingerprint)
    if cache.get("signature") == signature:
        return {**cache["bundle"], "cache_hit": True}
    frames = {kind: [] for kind in ("sold", "summary", "invoice")}
    merchants, audit, errors, invalid_kinds = {}, [], [], set()
    for kind in frames:
        files = sources.get(kind, [])
        if not files:
            errors.append(f"{kind}: belum ada file.")
            invalid_kinds.add(kind)
            continue
        seen, found = set(), set()
        for name, data in files:
            digest = hashlib.sha256(data).hexdigest()
            if digest in seen:
                errors.append(f"{name}: isi file duplikat pada uploader {kind}.")
                invalid_kinds.add(kind)
                continue
            seen.add(digest)
            try:
                raw, b8 = read_first_sheet_bytes(name, data, kind=kind)
                raw = prepare_merchant_rows(raw, kind, b8)
                typed = (_sold_rows(raw) if kind == "sold" else prepare_summary(raw, date_order)
                         if kind == "summary" else prepare_invoice(raw, date_order))
                if typed.is_empty():
                    raise ValueError("Tiket Terjual tidak memiliki data selain Lintasan.")
                found.update(typed.get_column(MERCHANT_KEY).unique().to_list())
                if kind != "sold":
                    frames[kind].append(typed)
                # Small per-merchant audit records; transaction expressions stay native Polars.
                for (merchant,), group in typed.partition_by(MERCHANT_KEY, as_dict=True).items():
                    if kind == "sold":
                        # Parse each file separately so a table cannot hide a report
                        # or carry a Cabang/Pelabuhan into the next file or merchant.
                        totals, missing = _sold_amounts(group)
                        frames[kind].append(totals.with_columns(pl.lit(merchant).alias(MERCHANT_KEY)))
                        stats = {"Baris": group.height, "Pelabuhan tidak dikenal": missing,
                                 "Nominal gagal": 0, "Tanggal gagal": 0}
                    else:
                        stats = _audit_frame(group, kind)
                    audit.append({"File": name, "Jenis": kind, MERCHANT_KEY: merchant, **stats})
            except Exception as exc:
                errors.append(f"{name}: {exc}")
                invalid_kinds.add(kind)
        if not found:
            errors.append(f"{kind}: tidak ada Merchant yang ditemukan.")
            invalid_kinds.add(kind)
        merchants[kind] = sorted(found)
    if errors:
        raise SourceValidationError("\n".join(errors), merchants, invalid_kinds)
    combined = {kind: pl.concat(value, how="diagonal_relaxed") for kind, value in frames.items()}
    audit_frame = pl.DataFrame(audit)
    merchant_counts = {
        kind: dict(audit_frame.filter(pl.col("Jenis") == kind).group_by(MERCHANT_KEY)
                   .agg(pl.col("Baris").sum()).iter_rows())
        for kind in frames
    }
    sold = combined["sold"].group_by([MERCHANT_KEY, PORT_KEY]).agg(pl.col(AMOUNT_KEY).sum())
    bundle = {"sold": sold,
              "summary": combined["summary"], "invoice": combined["invoice"],
              "merchants": merchants, "merchant_counts": merchant_counts,
              "audit": audit_frame, "cache_hit": False}
    cache.clear()
    cache.update({"signature": signature, "bundle": bundle})
    return bundle


def input_signature(sources: dict, parameters: tuple) -> tuple:
    return (ENGINE_VERSION, parameters,
            tuple((kind, name, hashlib.sha256(data).hexdigest())
                  for kind in ("sold", "summary", "invoice") for name, data in sources.get(kind, [])))


def _clear_result() -> None:
    for key in ("result_signature", "reconciliation_df", "ntg_inspection_df", "processing_metrics", "merchant_info", "audit"):
        st.session_state.pop(key, None)


def preview_file_headers(sources: dict, date_order: str, cache: dict, preview_cache: dict) -> dict:
    """Prepare on Cek Merchant; retain validation results in session state.

    This does not call build_reconciliation or write to Google Sheets. Successful
    preparation leaves the typed frames in the existing pipeline cache, so the
    subsequent reconciliation does not reopen Excel/CSV files.
    """
    signature = input_signature(sources, date_order)
    if cache.get("signature") != signature:
        cache.clear()
    if (preview_cache.get("signature") == signature
            and (not preview_cache.get("valid") or cache.get("signature") == signature)):
        return preview_cache
    preview_cache.clear()
    if not all(sources.get(kind) for kind in ("sold", "summary", "invoice")):
        preview_cache.update(signature=signature, valid=False, ready=False, merchants={}, errors="",
                             merchant_counts={}, invalid_kinds=set(), mismatch=False, seconds=0.0)
        return preview_cache
    started = perf_counter()
    try:
        bundle = load_pipeline(sources, date_order, cache)
        preview_cache.update(valid=True, ready=True, merchants=bundle["merchants"],
                             merchant_counts=bundle["merchant_counts"], errors="", invalid_kinds=set(), mismatch=False)
    except SourceValidationError as exc:
        cache.clear()
        preview_cache.update(valid=False, ready=True, merchants=exc.merchants,
                             merchant_counts={}, errors=str(exc), invalid_kinds=exc.invalid_kinds, mismatch=exc.mismatch)
    except Exception as exc:
        cache.clear()
        preview_cache.update(valid=False, ready=True, merchants={}, errors=str(exc),
                             merchant_counts={}, invalid_kinds={"sold", "summary", "invoice"}, mismatch=False)
    preview_cache.update(signature=signature, seconds=perf_counter() - started)
    return preview_cache


def main() -> None:
    st.set_page_config(page_title="Rekonsiliasi Sales Channel", layout="wide")
    st.title("Rekonsiliasi Sales Channel")
    st.caption("Engine data: Polars • Excel: Calamine • Parsing satu kali per set file")
    st.session_state.setdefault("uploader_key", 0)
    st.session_state.setdefault("polars_cache", {})
    st.session_state.setdefault("file_header_preview", {})
    today = datetime.now(WIB).date()
    with st.sidebar:
        st.subheader("Parameter Merchant")
        selected_merchant = st.selectbox(
            "Merchant", options=MERCHANT_OPTIONS, key="selected_merchant",
            help="Hanya baris merchant terpilih dari seluruh file yang dihitung. File boleh berisi beberapa merchant.",
        )
        merchant_check_slot = st.empty()
        st.divider()
        st.subheader("Parameter Waktu")
        addition_range = st.date_input("Rentang Penambahan / Pengurangan", value=(today, today),
                                       key="penambahan_pengurangan_range")
        ntg_range = st.date_input("Rentang Tanggal Naik Turun Golongan", value=(today, today), key="ntg_range")
        with st.expander("Format tanggal file"):
            date_order = st.selectbox("Urutan tanggal numerik non-ISO", options=["MDY", "DMY"],
                                     format_func=lambda v: "MM/DD/YYYY — kompatibel kode lama" if v == "MDY" else "DD/MM/YYYY — Indonesia")
            st.caption("Tanggal ISO dan bulan bahasa Inggris tidak terpengaruh pilihan ini.")
        st.divider()
        st.subheader("Uploader File")
        st.caption("Excel memakai sheet 1. Baris difilter menurut kolom Merchant / Nama Merchant / Sales Channel. "
                   "Tiket Terjual tanpa kolom tersebut memakai B8 atau baris berlabel Merchant. "
                   "Baris dengan Merchant kosong tidak ikut dihitung.")
        st.caption("Tiket Terjual hanya memakai Cabang atau Pelabuhan sebagai asal. "
                   "Baris dan kolom Lintasan diabaikan.")
        uploaded = {}
        for kind, label in [("sold", "Tiket Terjual"), ("summary", "Tiket Summary"), ("invoice", "Invoice")]:
            uploaded[kind] = st.file_uploader(label, type=["xlsx", "xls", "xlsm", "csv"],
                                               accept_multiple_files=True,
                                               key=f"{kind}_uploader_{st.session_state['uploader_key']}")
        check_merchant = merchant_check_slot.button(
            "Cek Merchant", key="check_merchant", type="secondary", width="content",
            disabled=not all(uploaded.values()),
            help="Unggah ketiga jenis file, lalu klik untuk memeriksa merchant dan menyiapkan data.",
        )
        fidias = st.file_uploader("Rekap Pembayaran FIDIAS", type=["xlsx", "xls", "xlsm", "csv"],
                                 accept_multiple_files=True, key=f"fidias_uploader_{st.session_state['uploader_key']}")
        if fidias:
            st.info("Seperti kode awal, file FIDIAS belum masuk rumus dan Nomor SPM belum diisi otomatis.")
        st.divider()
        if st.button("Hapus Semua File Uploader", type="primary", width="stretch"):
            st.session_state["uploader_key"] += 1
            st.session_state["polars_cache"] = {}
            st.session_state["file_header_preview"] = {}
            _clear_result()
            st.rerun()
    sources = {kind: [(f.name, f.getvalue()) for f in files] for kind, files in uploaded.items()}
    cache = st.session_state["polars_cache"]
    preview_cache = st.session_state["file_header_preview"]
    preview_signature = input_signature(sources, date_order)
    # Changed inputs invalidate results immediately, but never trigger file parsing.
    if (preview_cache.get("signature") != preview_signature
            or (preview_cache.get("valid") and cache.get("signature") != preview_signature)):
        cache.clear()
        preview_cache.clear()
        preview_cache.update(signature=preview_signature, valid=False, ready=False, merchants={}, errors="",
                             merchant_counts={}, invalid_kinds=set(), mismatch=False, seconds=0.0)
        _clear_result()
    if check_merchant:
        # Explicit clicks can retry a failed check. Prepared data is reused if still current.
        preview_cache.clear()
        with st.spinner("Memeriksa merchant dan menyiapkan file…"):
            preview_file_headers(sources, date_order, cache, preview_cache)
    preview = preview_cache
    selected_counts = {kind: preview["merchant_counts"].get(kind, {}).get(selected_merchant, 0)
                       for kind in ("sold", "summary", "invoice")}
    ready = preview["valid"] and any(selected_counts.values())
    if not ready:
        _clear_result()
    if any(sources.values()):
        st.markdown("##### Hasil Deteksi File Unggahan")
        cols = st.columns(3)
        for col, kind, label in zip(cols, ("sold", "summary", "invoice"),
                                    ("Tiket Terjual", "Tiket Summary", "Invoice")):
            if not preview["ready"]:
                message = "Belum diperiksa" if sources[kind] else "Belum diunggah"
                col.info(f"{label}: {message}")
            else:
                merchants = " / ".join(preview["merchants"].get(kind, [])) or "Tidak Ditemukan"
                if kind in preview["invalid_kinds"]:
                    col.error(f"{label}: {merchants}")
                elif preview["valid"]:
                    count = selected_counts[kind]
                    (col.success if count else col.warning)(f"{label}: {count:,} baris {selected_merchant}")
                else:
                    col.info(f"{label}: {merchants}")
                col.caption(f"Merchant terdeteksi: {merchants}")
        if not preview["ready"]:
            st.info("Klik Cek Merchant di sidebar untuk memulai pemeriksaan file."
                    if all(sources.values()) else
                    "Unggah Tiket Terjual, Tiket Summary, dan Invoice untuk mengaktifkan Cek Merchant.")
        elif ready:
            st.caption(f"Hanya data {selected_merchant} yang akan direkonsiliasi. Tekan Proses Rekonsiliasi. "
                       f"Pemeriksaan file selesai dalam {preview['seconds']:.2f} detik.")
            missing = [label for kind, label in (("sold", "Tiket Terjual"), ("summary", "Tiket Summary"),
                                                ("invoice", "Invoice")) if not selected_counts[kind]]
            if missing:
                st.warning(f"Tidak ada baris {selected_merchant} pada {', '.join(missing)}. "
                           "Kontribusi data tersebut dalam rekonsiliasi dihitung 0.")
        elif preview["valid"]:
            st.warning(f"Tidak ada data {selected_merchant} pada file unggahan. Pilih merchant lain atau unggah file yang sesuai.")
        elif preview["errors"]:
            st.warning("File belum sesuai. Perbaiki unggahan sebelum menjalankan rekonsiliasi.")
            with st.expander("Detail pemeriksaan file", expanded=True):
                st.error(preview["errors"])
    addition_dates = normalize_date_range_input(addition_range)
    ntg_dates = normalize_date_range_input(ntg_range)
    if addition_dates is None or ntg_dates is None:
        _clear_result()
        st.info("Lengkapi tanggal awal dan akhir untuk kedua rentang.")
        return
    addition, deduction = addition_dates
    ntg_start, ntg_end = ntg_dates
    addition_label = format_date_range_to_string(addition, deduction)
    ntg_label = format_date_range_to_string(ntg_start, ntg_end)
    bulan, tahun = INDONESIAN_MONTHS[ntg_start.month], str(ntg_start.year)
    parameters = (selected_merchant, addition, deduction, ntg_start, ntg_end, date_order)
    signature = input_signature(sources, parameters)
    if st.session_state.get("result_signature") not in (None, signature):
        _clear_result()
        st.info("File atau parameter berubah. Hitung ulang sebelum sync.")
    label = "🔄 Hitung Ulang Data (Re-calculate)" if st.session_state.get("result_signature") == signature else "▶️ Proses Rekonsiliasi"
    if st.button(label, type="primary", width="stretch", disabled=not ready):
        _clear_result()
        progress = st.progress(0, text="Menggunakan file yang sudah diperiksa…")
        started = perf_counter()
        try:
            bundle = select_merchant_bundle(
                load_pipeline(sources, date_order, st.session_state["polars_cache"]), selected_merchant,
            )
            read_seconds = perf_counter() - started
            progress.progress(75, text="Menghitung rekonsiliasi dan tabel inspeksi…")
            result, inspection = build_reconciliation(
                bundle["sold"], bundle["summary"], bundle["invoice"], addition, deduction,
                ntg_start, ntg_end, selected_merchant, bulan, tahun, addition_label, ntg_label,
                prepared=True, date_order=date_order,
            )
            elapsed = perf_counter() - started
            st.session_state.update({
                "result_signature": signature, "reconciliation_df": result, "ntg_inspection_df": inspection,
                "merchant_info": bundle["merchants"], "audit": bundle["audit"],
                "processing_metrics": {"total": elapsed, "read": read_seconds, "calculate": elapsed - read_seconds,
                                       "cache_hit": bundle["cache_hit"], "precheck": preview["seconds"]},
            })
            progress.progress(100, text="Selesai.")
            st.rerun()
        except Exception as exc:
            st.error(f"Proses dihentikan. Tidak ada hasil parsial yang bisa di-sync.\n\n{exc}")
        finally:
            progress.empty()
    processed = st.session_state.get("result_signature") == signature
    if processed:
        metrics = st.session_state["processing_metrics"]
        st.success(f"Rekonsiliasi {selected_merchant} selesai dalam {metrics['total']:.2f} detik menggunakan file yang sudah diperiksa. "
                   f"Pemeriksaan file sebelumnya: {metrics['precheck']:.2f} detik.")
        display, inspection = st.session_state["reconciliation_df"], st.session_state["ntg_inspection_df"]
    else:
        display, inspection = empty_tables(selected_merchant, bulan, tahun, addition_label, ntg_label)
    st.dataframe(format_currency_columns(display, NUMERIC_COLUMNS).to_arrow(), width="stretch", height=420)
    if processed:
        audit = st.session_state["audit"]
        parsing_errors = audit.select((pl.col("Nominal gagal") + pl.col("Tanggal gagal")).sum()).item()
        unassigned = audit.filter(pl.col("Jenis") == "sold").get_column("Pelabuhan tidak dikenal").sum()
        if unassigned:
            st.warning(f"Tiket Terjual memiliki {unassigned:,} baris bernominal tanpa Cabang atau Pelabuhan "
                       "yang dikenali. Baris tersebut tidak dihitung. Periksa file sebelum sinkronisasi.")
        with st.expander("Pemeriksaan pembacaan file"):
            st.dataframe(audit.to_arrow(), width="stretch")
            st.caption(f"Audit hanya mencakup baris {selected_merchant}. Pelabuhan di luar daftar tidak masuk agregasi. "
                       "Pada Tiket Terjual, baris Lintasan diabaikan. Pemeriksaan nominal dan tanggal "
                       "hanya mencakup Tiket Summary dan Invoice.")
        if parsing_errors:
            st.warning("Ada nominal/tanggal yang gagal diparse. Hasil hanya untuk pemeriksaan; sync diblokir. "
                       "Periksa format file atau pilihan MDY/DMY, lalu proses kembali.")
        if st.button("☁️ Sync Hasil ke Google Sheets", type="primary", disabled=bool(parsing_errors)):
            sync_df = display.filter((pl.col("Pelabuhan (ASAL)") != "TOTAL") & (pl.col("Nominal Pinbuk") != 0))
            if sync_df.is_empty():
                st.warning("Semua Nominal Pinbuk 0. Tidak ada data yang perlu di-sync.")
            else:
                sync_df = sync_df.with_columns(pl.lit(datetime.now(WIB).strftime("%Y-%m-%d %H:%M:%S")).alias("Updated At"))
                with st.spinner("Mengunggah data ke Google Sheets…"):
                    try:
                        target = st.secrets["google_sheets_sync_sales_channel"]["sheet_name_1"]
                        ok, message = push_to_google_sheets(sync_df, target, "upsert", SYNC_KEYS)
                    except Exception:
                        ok, message = False, "Konfigurasi Google Sheets pada secrets belum lengkap."
                    (st.success if ok else st.error)(message)
    with st.expander("Tabel Inspeksi Naik Turun Golongan", expanded=True):
        view = format_currency_columns(inspection, ["Nominal Invoice", "Nominal Tiket Summary", "Selisih NTG",
                                                     "Jumlah Baris Invoice", "Jumlah Baris Tiket Summary"])
        view = format_datetime_columns(view, ["Tanggal Invoice Min", "Tanggal Invoice Max", "Tanggal Summary Min", "Tanggal Summary Max"])
        st.dataframe(view.to_arrow(), width="stretch", height=420)


if __name__ == "__main__":
    main()
