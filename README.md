# Satellite Imagery-Based Property Valuation

A research prototype that estimates residential property prices using structured housing attributes and satellite imagery. This repository extends the original project into a reproducible, modular ML pipeline with a geographic holdout benchmark, model diagnostics, a REST inference service and an interactive dashboard.

**Status:** Updated implementation tested end to end on synthetic data. Real-data benchmarks require the original housing spreadsheets, satellite images and pretrained ResNet18 weights. The updated performance on real properties has not yet been measured.

## Architecture

```mermaid
flowchart TD
    A["Housing spreadsheet"] --> C["Clean and align by property ID"]
    B["Local images or Mapbox"] --> C
    C --> D["Pretrained ResNet18 embeddings"]
    C --> E["Tabular attributes"]
    D --> F["Geographic group holdout"]
    E --> F
    F --> H["Training-only preprocessing and PCA"]
    H --> I["Random Forest benchmark"]
    H --> J["Optional XGBoost benchmark"]
    I --> K["Metrics and trusted model bundle"]
    J --> K
    K --> L["FastAPI inference"]
    L --> M["Streamlit dashboard"]
```

## What is implemented

- Coordinate-based satellite image retrieval with bounded retries, concurrency, image validation and caching.
- Secure configuration through the `MAPBOX_TOKEN` environment variable.
- ResNet18 feature extraction using pretrained weights with the classifier removed (512 dimensions).
- Consistent alignment of housing rows and imagery by property ID, with duplicate and missing-image diagnostics.
- One geographic group holdout shared by tabular-only, image-only, raw fusion and PCA fusion regressors. Optional XGBoost uses the same rows.
- Imputation, categorical encoding and PCA fitted only on the training fold through a scikit-learn pipeline.
- Model evaluation using MAE, RMSE and R², plus block permutation sensitivity on held-out data.
- Optional MLflow experiment tracking of parameters, metrics and aggregate results.
- FastAPI REST endpoints, Streamlit dashboard, batch prediction, Docker Compose and CI tests.

The synthetic demo uses a lightweight pixel encoder instead of ResNet18 and is **only a functional smoke test**.

## Quick start (Windows PowerShell)

Python 3.11 or 3.12 is recommended. From the extracted repository directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-core.txt
python -m pip install streamlit
python -m property_valuation.train --demo --trees 30 --output artifacts/demo
$env:MODEL_PATH = "artifacts/demo/model.joblib"
python -m uvicorn property_valuation.api:app --host 127.0.0.1 --port 8000
```

Open another terminal in the same directory:

```powershell
.\.venv\Scripts\Activate.ps1
python -m streamlit run app.py
```

Open [the dashboard](http://localhost:8501) and [the interactive API documentation](http://127.0.0.1:8000/docs). Select **Use generated example**, then estimate a price. The interface identifies the model as synthetic.

On macOS/Linux use `source .venv/bin/activate` and `export MODEL_PATH=artifacts/demo/model.joblib`.

## Real data: setup and training

Install the full dependency set for ResNet18, optional XGBoost, MLflow and dashboard support.

```powershell
python -m pip install -r requirements.txt
```

Use your own authorized copy of the original housing dataset. The source files and images are not included in this repository. Use CSV or XLSX with these required fields:

| Column | Purpose |
|---|---|
| id | Property identifier, corresponding to image filename |
| lat, long | Property coordinates (decimal degrees) |
| price | Positive target value in the training dataset's currency/units |
| bedrooms, bathrooms, sqft_living, sqft_lot, floors, grade, etc. | Supported optional property attributes |
| zipcode | Optional categorical location feature |
| date | Optional transaction date used when resolving duplicates |

Place training data at `data/train.xlsx`, test data at `data/test.xlsx` and image files in `images/train/` and `images/test/`. File names must be their property IDs (e.g. `123456.png`).

If you already have images, skip acquisition. Otherwise, create a new Mapbox token with the minimum permissions required and set it in the shell. Mapbox usage may incur charges; verify pricing and image usage rights. Do not commit the token or redistribute downloaded images without authorization.

```powershell
$env:MAPBOX_TOKEN = "YOUR_OWN_TOKEN"
python data_fetcher.py --table data/train.xlsx --output images/train --limit 100
```

The default fetch limit is 100. Increase the limit deliberately, or use `--limit 0` to request all eligible properties after checking quota. Fetch test images the same way if needed.

```powershell
python -m property_valuation.train --table data/train.xlsx --images images/train --output artifacts/real --trees 300 --xgboost --mlflow
```

The first ResNet18 run downloads model weights if they are not cached. With many images, CPU inference and model training can take substantial time. Remove `--xgboost` or `--mlflow` if you have not installed those optional dependencies.

Use MLflow locally to explore the recorded metrics:

```powershell
mlflow ui --host 127.0.0.1 --port 5000
```

Open [MLflow](http://127.0.0.1:5000). Use `--tracking-uri` only if you intentionally want to send aggregate metrics to a configured experiment server. Private records, image files and model bundles are not automatically logged to MLflow.

The training command produces:

- `artifacts/real/model.joblib` — fitted PCA fusion candidate, trained on the training fold.
- `artifacts/real/metrics.json` — aggregate benchmark/diagnostics.
- `artifacts/real/split.csv` — property IDs and fold memberships; keep private.
- `artifacts/real/skipped.csv` — unmatched or unreadable images; keep private.

For serving the real model:

```powershell
$env:MODEL_PATH = "artifacts/real/model.joblib"
python -m uvicorn property_valuation.api:app --host 127.0.0.1 --port 8000
```

For test-set inference (requires corresponding images):

```powershell
python -m property_valuation.batch_predict --model artifacts/real/model.joblib --table data/test.xlsx --images images/test --output artifacts/real/predictions.csv
```

Predictions are only returned for aligned, readable images, with skipped rows reported separately. For competition submission, verify the expected IDs and handle missing predictions before uploading.

## Evaluation protocol

All comparison models use the same eligible image-aligned data and one fixed geographic holdout. Repeated property IDs are resolved before splitting, and geographic grid cells cannot cross the split. This reduces nearby-property leakage but does not guarantee complete spatial or temporal independence. For a rigorous future evaluation, also use spatially separated regions and chronological splits, several seeds, uncertainty estimates and independent out-of-region data.

| Variant | Inputs | Estimator |
|---|---|---|
| Tabular only | Housing attributes | Random Forest |
| Image only | Raw image embeddings | Random Forest |
| Raw fusion | Housing + raw embeddings | Random Forest |
| PCA fusion | Housing + training-fitted PCA embeddings | Random Forest |
| Optional XGBoost | Housing + raw embeddings | XGBoost |

The Random Forest configurations are held constant across variants. PCA uses up to 64 components, limited by training rows and embedding dimensions. The served model is the prespecified PCA fusion candidate rather than a model selected by holdout score. If a different model is desired, select it with an additional tuning split and measure on untouched data. Block permutation MAE changes measure sensitivity to each input modality, not causal impact. Grad-CAM is not claimed here: the final Random Forest is not differentiable through the image backbone.

### Historical results from the original notebooks

The original saved outputs record R² values of 0.6829 for raw multimodal Random Forest, 0.6691 for XGBoost, and 0.7659 for PCA multimodal Random Forest. A separate preprocessing notebook reports a tabular baseline of 0.8640 on a different experiment. The old README duplicated the raw fusion result under the tabular baseline label. PCA was also fitted before splitting and feature preprocessing varied. These figures should not be presented as an apples-to-apples improvement.

**The updated real-data results table is intentionally blank until you rerun the corrected pipeline.** See `examples/synthetic_demo_metrics.json` for a clearly labeled synthetic functional check, not a property valuation benchmark.

## API

Run the service locally. Do not deploy publicly without authentication, rate limiting, TLS and an appropriate data handling policy.

| Method | Endpoint | Description |
|---|---|---|
| GET | /health | Checks model availability |
| GET | /metadata | Feature schema, training defaults and aggregate metrics |
| POST | /predict | Estimates value from attributes and one image source |

Example local Python client:

```python
import base64, json, urllib.request

base = "http://127.0.0.1:8000"
metadata = json.load(urllib.request.urlopen(base + "/metadata"))
with open("demo/images/demo-0000.png", "rb") as f:
    image = base64.b64encode(f.read()).decode()
payload = {"attributes": metadata["defaults"], "image_base64": image}
req = urllib.request.Request(base + "/predict", data=json.dumps(payload).encode(),
                             headers={"Content-Type": "application/json"})
print(json.load(urllib.request.urlopen(req)))
```

Alternatively, send attributes including latitude and longitude plus `"fetch_satellite": true` and omit the base64 image. The server calls Mapbox only when explicitly asked. Uploaded images are not retained by the API. Model bundles use joblib serialization; only load a bundle generated by your own trusted training job.

## Docker Compose

With Docker Desktop installed:

```powershell
docker compose run --rm trainer
docker compose up --build api dashboard
```

Visit localhost:8501. The default image is a CPU-only synthetic demonstration and does not install PyTorch.

For real ResNet18 training within Docker, set `INSTALL_RESNET=true` and configure the real artifact path. This builds a larger CPU image.

```powershell
$env:INSTALL_RESNET = "true"
docker compose build trainer api dashboard
docker compose run --rm trainer python -m property_valuation.train --table data/train.xlsx --images images/train --output artifacts/real
$env:MODEL_PATH = "artifacts/real/model.joblib"
docker compose up --build api dashboard
```

The Compose trainer mounts `data` and `images` read-only; fetch real imagery beforehand. Optional MLflow/XGBoost packages are installed in the full local Python setup, not in the default Docker image. Docker builds have not been executed in the provided environment.

## Tests

```powershell
python -m unittest discover -s tests -v
```

The test suite uses synthetic inputs and tests shared train/holdout groups, PCA fitting, metric generation, property ID validation, feature alignment and the FastAPI endpoint. The GitHub Actions workflow runs these tests on push and pull request.

## Repository layout

```text
property_valuation/
  data.py              # spreadsheet loading, deduplication, image alignment
  features.py          # inference-compatible feature extraction
  mapbox.py            # image download, retry and cache logic
  train.py             # same-split training, evaluation, artifacts, MLflow
  inference.py         # shared prediction implementation
  api.py               # API and validation
  batch_predict.py     # test spreadsheet predictions
  demo_data.py         # synthetic test data
app.py                 # Streamlit dashboard
data_fetcher.py        # image acquisition CLI
tests/                  # automated synthetic tests
examples/               # synthetic demo aggregate metrics
legacy/                 # original notebooks and original README
report/                 # original historical PDF report
Dockerfile
compose.yaml
requirements.txt
requirements-core.txt
```

## Original work and limitations

The original experimental materials are preserved in [legacy](legacy/) and the [historical project report](report/Satellite%20Imagery.pdf). Historical numerical outputs are retained for reference and not independently verified. The previous hardcoded Mapbox token was redacted from the downloaded source. Rotate the old token in your account and review its usage because the original public GitHub history may still contain it.

This project is a learning/research prototype, not a certified property appraisal. Price estimates are model and dataset dependent. Satellite imagery may be outdated and cannot represent all structural, legal or market factors. No live Mapbox request, real dataset retraining, paid service configuration or hosted deployment was performed during this upgrade.
