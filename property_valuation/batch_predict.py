"""Predict on a spreadsheet using local images; report skipped rows explicitly."""
import argparse
from pathlib import Path
import pandas as pd
from .data import load_table, align_images
from .features import make_tabular, fused_frame
from .inference import load_bundle


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model", default="artifacts/model.joblib")
    p.add_argument("--table", required=True)
    p.add_argument("--images", required=True)
    p.add_argument("--output", default="artifacts/predictions.csv")
    a = p.parse_args()
    b = load_bundle(a.model)
    frame, info = load_table(a.table, training=False)
    frame, emb, skipped = align_images(frame, a.images, b["encoder"])
    X = fused_frame(make_tabular(frame, b["numeric"], b["categorical"]), emb)
    out = Path(a.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"id": frame.id, "price": b["model"].predict(X)}).to_csv(out, index=False)
    pd.DataFrame(skipped, columns=["id", "reason"]).to_csv(out.with_suffix(".skipped.csv"), index=False)
    print(f"Predicted {len(frame)} rows; skipped {len(skipped)} image rows. Input diagnostics: {info}")
if __name__ == "__main__":
    main()
