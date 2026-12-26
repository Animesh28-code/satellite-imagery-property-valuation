"""Shared inference from a trusted local model bundle."""
from functools import lru_cache
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from .features import make_tabular, fused_frame, image_embedding, read_image

@lru_cache(maxsize=2)
def load_bundle(path):
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError("Model missing. Run training first and set MODEL_PATH if needed.")
    # Joblib/pickle can execute code; only load your own trusted training output.
    return joblib.load(path)


def predict(bundle, attributes, image_bytes):
    allowed = set(bundle["numeric"] + bundle["categorical"])
    if unknown := set(attributes) - allowed:
        raise ValueError(f"Unsupported property attributes: {sorted(unknown)}")
    if not any(value is not None and value != "" for value in attributes.values()):
        raise ValueError("Supply at least one property attribute.")
    for k in bundle["numeric"]:
        v = attributes.get(k)
        if v is not None:
            try:
                n = float(v)
                if not np.isfinite(n): raise ValueError()
            except (ValueError, TypeError):
                raise ValueError(f"{k} must be a finite number.") from None
    if attributes.get("lat") is not None and not -85 <= float(attributes["lat"]) <= 85:
        raise ValueError("Latitude outside supported bounds.")
    if attributes.get("long") is not None and not -180 <= float(attributes["long"]) <= 180:
        raise ValueError("Longitude outside supported bounds.")
    frame = pd.DataFrame([attributes])
    tab = make_tabular(frame, bundle["numeric"], bundle["categorical"])
    emb = image_embedding(read_image(image_bytes), bundle["encoder"]).reshape(1, -1)
    if emb.shape[1] != bundle["report"]["image_embedding_dim"]:
        raise ValueError("Embedding size differs from model.")
    return float(bundle["model"].predict(fused_frame(tab, emb))[0])
