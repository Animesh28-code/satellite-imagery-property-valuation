"""Leakage-conscious, same-split regression benchmark and model artifact generation."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.decomposition import PCA
from sklearn.ensemble import RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import GroupShuffleSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder
from .data import align_images, load_table
from .features import NUMERIC, CATEGORICAL, make_tabular, fused_frame
from .demo_data import generate


def make_model(numeric, categorical, images, variant, pca_components, trees, seed):
    branches = []
    if variant != "image_only":
        if numeric:
            branches.append(("numeric", SimpleImputer(strategy="median", keep_empty_features=True), numeric))
        if categorical:
            cat = Pipeline([("fill", SimpleImputer(strategy="constant", fill_value="missing")),
                            ("encode", OneHotEncoder(handle_unknown="ignore", sparse_output=False))])
            branches.append(("categorical", cat, categorical))
    if variant != "tabular_only":
        img = PCA(n_components=pca_components, random_state=seed) if variant == "fusion_pca" else "passthrough"
        branches.append(("image", img, images))
    if variant == "fusion_xgboost":
        from xgboost import XGBRegressor
        regressor = XGBRegressor(n_estimators=trees, max_depth=6, learning_rate=.05,
                                 subsample=.8, colsample_bytree=.8, random_state=seed, n_jobs=2)
    else:
        regressor = RandomForestRegressor(n_estimators=trees, random_state=seed, n_jobs=-1)
    return Pipeline([("features", ColumnTransformer(branches, remainder="drop", sparse_threshold=0)),
                     ("regressor", regressor)])


def spatial_split(frame, seed, grid_degrees):
    if grid_degrees <= 0:
        raise ValueError("Spatial grid size must be positive.")
    groups = (np.floor(frame.lat / grid_degrees).astype(int).astype(str) + ":" +
              np.floor(frame["long"] / grid_degrees).astype(int).astype(str))
    if groups.nunique() < 3:
        raise ValueError("Need at least three distinct geographic grid cells; reduce --grid-degrees.")
    train, val = next(GroupShuffleSplit(n_splits=1, test_size=.2, random_state=seed).split(frame, groups=groups))
    if len(train) < 5 or len(val) < 2:
        raise ValueError("Not enough training/holdout rows after geographic split.")
    assert not set(groups.iloc[train]) & set(groups.iloc[val])
    assert not set(frame.id.iloc[train]) & set(frame.id.iloc[val])
    return train, val, groups


def evaluate(y, pred):
    return {"mae": float(mean_absolute_error(y, pred)),
            "rmse": float(np.sqrt(mean_squared_error(y, pred))),
            "r2": float(r2_score(y, pred))}


def train(table, image_dir, out_dir, encoder="resnet18", demo=False, seed=42, trees=300,
          grid_degrees=.05, use_xgboost=False, use_mlflow=False, tracking_uri=None):
    if (encoder == "demo") != demo:
        raise ValueError("Synthetic encoder is reserved for explicit demo runs.")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    frame, stats = load_table(table)
    frame, emb, skipped = align_images(frame, image_dir, encoder)
    nums = [n for n in NUMERIC if n in frame and pd.to_numeric(frame[n], errors="coerce").notna().any()]
    cats = [n for n in CATEGORICAL if n in frame and frame[n].notna().any()]
    if not nums:
        raise ValueError("No supported numeric housing attributes.")
    X = fused_frame(make_tabular(frame, nums, cats), emb)
    y = frame.price.astype(float)
    img_cols = list(X.columns[len(nums) + len(cats):])
    tr, va, groups = spatial_split(frame, seed, grid_degrees)
    n_components = min(64, len(tr), len(img_cols))
    variants = ["tabular_only", "image_only", "fusion_raw", "fusion_pca"]
    if use_xgboost:
        variants.append("fusion_xgboost")
    metrics = {}
    selected = None
    for variant in variants:
        model = make_model(nums, cats, img_cols, variant, n_components, trees, seed)
        model.fit(X.iloc[tr], y.iloc[tr])
        metrics[variant] = evaluate(y.iloc[va], model.predict(X.iloc[va]))
        if variant == "fusion_pca":
            selected = model
    # Use the prespecified PCA fusion candidate, regardless of holdout ranking.
    # Do not select the best model using this held-out set and report it as unbiased.
    defaults = {k: float(pd.to_numeric(frame.iloc[tr][k], errors="coerce").median()) for k in nums}
    for k in cats:
        modes = make_tabular(frame.iloc[tr], [], [k])[k].dropna().mode()
        defaults[k] = str(modes.iloc[0]) if len(modes) else ""
    # Block permutation on the holdout: perturb one modality at a time.
    # This estimates model sensitivity, not causal impact or pixel attribution.
    X_holdout = X.iloc[va].reset_index(drop=True)
    y_holdout = y.iloc[va].reset_index(drop=True)
    reference_mae = metrics["fusion_pca"]["mae"]
    rng = np.random.default_rng(seed)
    block_sensitivity = {}
    for name, columns in (("tabular", nums + cats), ("image", img_cols)):
        deltas = []
        for _ in range(3):
            perturbed = X_holdout.copy()
            permuted = X_holdout.iloc[rng.permutation(len(X_holdout))].reset_index(drop=True)
            perturbed[columns] = permuted[columns]
            deltas.append(mean_absolute_error(y_holdout, selected.predict(perturbed)) - reference_mae)
        block_sensitivity[name] = float(np.mean(deltas))
    report = {"dataset_kind": "synthetic_demo" if demo else "real_user_data",
              "encoder": encoder, "split": "geographic_grid_group_holdout",
              "grid_degrees": grid_degrees, "seed": seed, "trees": trees,
              "source_counts": stats, "aligned_rows": len(frame), "missing_or_invalid_images": len(skipped),
              "train_rows": len(tr), "validation_rows": len(va),
              "train_groups": int(groups.iloc[tr].nunique()), "validation_groups": int(groups.iloc[va].nunique()),
              "image_embedding_dim": emb.shape[1], "pca_components": n_components,
              "pca_explained_variance": float(selected.named_steps["features"].named_transformers_["image"].explained_variance_ratio_.sum()),
              "metrics": metrics, "holdout_block_permutation_mae_delta": block_sensitivity, "served_model": "fusion_pca",
              "note": "All metrics use the same held-out rows. PCA and preprocessing fit only on training rows."}
    bundle = {"model": selected, "numeric": nums, "categorical": cats, "encoder": encoder,
              "defaults": defaults, "report": report}
    joblib.dump(bundle, out / "model.joblib")
    (out / "metrics.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    train_indices = set(tr)
    pd.DataFrame({"id": frame.id, "group": groups, "split": ["train" if i in train_indices else "validation" for i in range(len(frame))]}).to_csv(out / "split.csv", index=False)
    pd.DataFrame(skipped, columns=["id", "reason"]).to_csv(out / "skipped.csv", index=False)
    if use_mlflow:
        import mlflow
        if tracking_uri:
            mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment("satellite-property-valuation")
        with mlflow.start_run():
            mlflow.log_params({"encoder": encoder, "dataset_kind": report["dataset_kind"],
                               "split": report["split"], "seed": seed, "trees": trees,
                               "pca_components": n_components, "grid_degrees": grid_degrees,
                               "train_rows": len(tr), "validation_rows": len(va)})
            mlflow.log_metrics({f"{variant}_{metric}": value for variant, scores in metrics.items()
                                for metric, value in scores.items()})
            mlflow.log_artifact(str(out / "metrics.json"))
            # Deliberately do not log the model, IDs, or private data to remote tracking.
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--table")
    p.add_argument("--images")
    p.add_argument("--output", default="artifacts")
    p.add_argument("--demo", action="store_true")
    p.add_argument("--demo-dir", default="demo")
    p.add_argument("--trees", type=int, default=300)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--grid-degrees", type=float, default=.05)
    p.add_argument("--xgboost", action="store_true")
    p.add_argument("--mlflow", action="store_true")
    p.add_argument("--tracking-uri")
    a = p.parse_args()
    if a.demo:
        if a.table or a.images:
            p.error("--demo generates its own inputs; omit --table and --images")
        table, images = generate(Path(a.demo_dir), seed=a.seed)
    else:
        if not a.table or not a.images:
            p.error("Provide --table and --images for actual training.")
        table, images = a.table, a.images
    report = train(table, images, a.output, "demo" if a.demo else "resnet18", a.demo, a.seed,
                   a.trees, a.grid_degrees, a.xgboost, a.mlflow, a.tracking_uri)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
