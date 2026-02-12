from __future__ import annotations

import pandas as pd

class ValidationError(Exception):
    pass

def validate_schema(df: pd.DataFrame, expected_columns: list[str]) -> None:
    missing = [c for c in expected_columns if c not in df.columns]
    extra = [c for c in df.columns if c not in expected_columns]
    if missing:
        raise ValidationError(f"Missing columns: {missing}")
    if extra:
        raise ValidationError(f"Unexpected columns: {extra}")

def validate_not_null(df: pd.DataFrame, required_columns: list[str]) -> None:
    null_counts = df[required_columns].isna().sum()
    bad = {col: int(cnt) for col, cnt in null_counts.items() if int(cnt) > 0}
    if bad:
        raise ValidationError(f"Nulls found in required columns: {bad}")

def coerce_types(df: pd.DataFrame, dtype_map: dict[str, str]) -> pd.DataFrame:
    """Best-effort type coercion."""
    out = df.copy()
    for col, dtype in dtype_map.items():
        if col not in out.columns:
            continue
        if dtype in ("int64", "int32"):
            out[col] = pd.to_numeric(out[col], errors="raise").astype(dtype)
        elif dtype in ("float64", "float32"):
            out[col] = pd.to_numeric(out[col], errors="raise").astype(dtype)
        elif dtype == "string":
            out[col] = out[col].astype("string")
        elif dtype == "datetime":
            out[col] = pd.to_datetime(out[col], errors="raise")
    return out
