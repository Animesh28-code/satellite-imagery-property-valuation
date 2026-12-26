"""Load the original spreadsheet format and align it with local images."""
from __future__ import annotations
from pathlib import Path
import re
import numpy as np
import pandas as pd
from PIL import Image
from .features import read_image, image_embedding

ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,80}$")


def load_table(path: str | Path, training: bool = True) -> tuple[pd.DataFrame, dict]:
    path = Path(path)
    if path.suffix.lower() in {".xlsx", ".xlsm"}:
        frame = pd.read_excel(path, dtype={"id": str})
    elif path.suffix.lower() == ".csv":
        frame = pd.read_csv(path, dtype={"id": str})
    else:
        raise ValueError("Expected .xlsx, .xlsm or .csv.")
    required = {"id", "lat", "long"} | ({"price"} if training else set())
    if not required <= set(frame.columns):
        raise ValueError(f"Missing columns: {sorted(required - set(frame.columns))}")
    before = len(frame)
    frame = frame.copy()
    frame["id"] = frame["id"].astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
    safe_ids = frame["id"].fillna("").map(lambda s: bool(ID_PATTERN.fullmatch(s)))
    for name in ("lat", "long"):
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    valid = safe_ids & frame.lat.between(-85, 85) & frame["long"].between(-180, 180)
    if training:
        frame["price"] = pd.to_numeric(frame["price"], errors="coerce")
        valid &= np.isfinite(frame.price) & (frame.price > 0)
    frame = frame.loc[valid].copy()
    invalid = before - len(frame)
    # Most recent recorded transaction per property (stable row order if no date).
    if "date" in frame:
        frame["_date_order"] = pd.to_datetime(frame.date, errors="coerce", format="mixed")
        frame = frame.sort_values("_date_order", na_position="first", kind="stable").drop(columns="_date_order")
    duplicates = int(frame.id.duplicated().sum())
    frame = frame.drop_duplicates("id", keep="last").reset_index(drop=True)
    return frame, {"input_rows": before, "invalid_rows": invalid, "duplicate_rows_removed": duplicates}


def find_image(folder: Path, property_id: str) -> Path | None:
    for suffix in (".png", ".jpg", ".jpeg", ".webp"):
        path = folder / (property_id + suffix)
        if path.is_file():
            return path
    return None


def align_images(frame: pd.DataFrame, image_folder: str | Path, encoder: str):
    folder = Path(image_folder)
    indices, embeddings, skipped = [], [], []
    for i, property_id in enumerate(frame.id):
        path = find_image(folder, property_id)
        if path is None:
            skipped.append({"id": property_id, "reason": "missing image"})
            continue
        try:
            im = read_image(path)
        except (OSError, ValueError, Image.DecompressionBombError):
            skipped.append({"id": property_id, "reason": "invalid image"})
            continue
        # Encoder/dependency errors must fail loudly instead of silently skipping rows.
        embeddings.append(image_embedding(im, encoder))
        indices.append(i)
    if not embeddings:
        raise ValueError("No usable aligned satellite images found. Fetch images or supply the image directory.")
    return frame.iloc[indices].reset_index(drop=True), np.stack(embeddings), skipped

