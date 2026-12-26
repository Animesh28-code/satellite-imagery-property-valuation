"""Streamlit dashboard backed by the FastAPI inference service."""
import base64
import json
import os
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import pandas as pd
import streamlit as st

BASE = os.environ.get("API_URL", "http://127.0.0.1:8000").rstrip("/")
LABELS = {"sqft_living": "Living area (sq ft)", "sqft_lot": "Lot area (sq ft)",
          "lat": "Latitude", "long": "Longitude", "yr_built": "Year built",
          "yr_renovated": "Year renovated", "sqft_above": "Above-ground area (sq ft)",
          "sqft_basement": "Basement area (sq ft)", "zipcode": "ZIP code",
          "sqft_living15": "Neighbouring living area", "sqft_lot15": "Neighbouring lot area"}


def request(path, body=None):
    req = Request(BASE + path, data=json.dumps(body).encode() if body is not None else None,
                  headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=90) as res:
            return json.load(res)
    except HTTPError as exc:
        try:
            detail = json.loads(exc.read()).get("detail", "API request failed")
        except (ValueError, OSError):
            detail = "API request failed"
        raise RuntimeError(str(detail)) from None
    except URLError:
        raise RuntimeError("The API is not reachable. Start FastAPI first.") from None


st.set_page_config(page_title="Satellite Property Valuation", page_icon="🏡", layout="wide")
st.title("Satellite Property Valuation")
st.caption("Combine property attributes with visual information from satellite imagery.")
try:
    metadata = request("/metadata")
except RuntimeError as exc:
    st.error(str(exc))
    st.code("python -m uvicorn property_valuation.api:app --host 127.0.0.1 --port 8000", language="bash")
    st.stop()

report = metadata["report"]
demo = report["dataset_kind"] == "synthetic_demo"
if demo:
    st.warning("Synthetic demonstration mode. Values and model metrics are generated using artificial data and images.")
else:
    st.info("Research model. The estimated price is expressed in the training dataset's target units.")

predict_tab, evaluation_tab = st.tabs(["Estimate a value", "Model evaluation"])
with predict_tab:
    a, b = st.columns([1, 1], gap="large")
    with a:
        st.subheader("Property attributes")
        attributes = {}
        fields = metadata["numeric"] + metadata["categorical"]
        defaults = metadata["defaults"]
        cols = st.columns(2)
        for i, name in enumerate(fields):
            label = LABELS.get(name, name.replace("_", " ").capitalize())
            with cols[i % 2]:
                if name in metadata["categorical"]:
                    attributes[name] = st.text_input(label, value=str(defaults.get(name, "")), key=name)
                elif name in {"lat", "long"}:
                    attributes[name] = st.number_input(label, value=float(defaults.get(name, 0)),
                        min_value=-85.0 if name == "lat" else -180.0,
                        max_value=85.0 if name == "lat" else 180.0, format="%.5f", key=name)
                else:
                    attributes[name] = st.number_input(label, value=float(defaults.get(name, 0)), key=name)
    with b:
        st.subheader("Satellite image")
        sample = Path("demo/images/demo-0000.png")
        options = ["Upload image", "Fetch from Mapbox"]
        if demo and sample.is_file():
            options.insert(0, "Use generated example")
        source = st.radio("Image source", options, horizontal=True)
        image = None
        if source == "Use generated example":
            image = sample.read_bytes()
            st.image(image, caption="Synthetic illustration, not real satellite imagery", width=224)
        elif source == "Upload image":
            upload = st.file_uploader("PNG, JPG or WebP (maximum 5 MiB)", type=["png", "jpg", "jpeg", "webp"])
            if upload:
                image = upload.getvalue()
                if len(image) > 5 * 1024 * 1024:
                    st.error("Image exceeds 5 MiB.")
                    image = None
                else:
                    st.image(image, caption="Uploaded image", width=224)
        else:
            st.caption("Uses the entered latitude and longitude. Requires a Mapbox token on the API server; the request may incur usage charges.")
        if st.button("Estimate property value", type="primary", use_container_width=True):
            if image is None and source != "Fetch from Mapbox":
                st.warning("Choose an image first.")
            else:
                try:
                    with st.spinner("Running inference…"):
                        st.session_state["prediction"] = request("/predict", {
                            "attributes": attributes,
                            "image_base64": base64.b64encode(image).decode() if image else None,
                            "fetch_satellite": source == "Fetch from Mapbox"})
                except RuntimeError as exc:
                    st.error(str(exc))
                    st.session_state.pop("prediction", None)
        if result := st.session_state.get("prediction"):
            st.metric("Estimated price (dataset units)", f"{result['predicted_price']:,.2f}")
            st.caption("Last submitted estimate · " + result["notice"] + " · " + result["model"])

with evaluation_tab:
    st.subheader("Held-out validation benchmark")
    c1, c2, c3 = st.columns(3)
    c1.metric("Aligned properties", report["aligned_rows"])
    c2.metric("Validation properties", report["validation_rows"])
    c3.metric("PCA dimensions", report["pca_components"])
    df = pd.DataFrame(report["metrics"]).T
    df.index.name = "Model"
    st.dataframe(df.style.format({"r2": "{:.4f}", "rmse": "{:,.2f}", "mae": "{:,.2f}"}), use_container_width=True)
    st.bar_chart(df[["r2"]])
    st.caption("Every model was scored using the same held-out geographic groups. Higher R² and lower RMSE/MAE are better.")
    if sensitivity := report.get("holdout_block_permutation_mae_delta"):
        st.subheader("Model sensitivity by input type")
        st.bar_chart(pd.DataFrame({"MAE increase": sensitivity}))
        st.caption("Average holdout MAE change when one input block is shuffled. This is diagnostic, not a causal explanation or a heatmap.")
    st.json({k: report[k] for k in ("dataset_kind", "encoder", "split", "grid_degrees", "seed", "train_groups", "validation_groups", "served_model")})
