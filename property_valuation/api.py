"""FastAPI service; uploaded images or explicit Mapbox retrieval."""
import base64
import binascii
import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from PIL import Image
from .features import MAX_IMAGE_BYTES
from .inference import load_bundle, predict
from .mapbox import fetch_image

app = FastAPI(title="Satellite Property Valuation", version="2.0.0")


def bundle():
    try:
        return load_bundle(os.getenv("MODEL_PATH", "artifacts/model.joblib"))
    except FileNotFoundError as exc:
        raise HTTPException(503, str(exc)) from None


class PredictionRequest(BaseModel):
    attributes: dict[str, float | str | None] = Field(max_length=30)
    image_base64: str | None = Field(default=None, max_length=(MAX_IMAGE_BYTES * 4 // 3 + 8))
    fetch_satellite: bool = False


@app.get("/health")
def health():
    b = bundle()
    return {"status": "ready", "dataset_kind": b["report"]["dataset_kind"]}


@app.get("/metadata")
def metadata():
    b = bundle()
    return {"numeric": b["numeric"], "categorical": b["categorical"], "defaults": b["defaults"],
            "report": b["report"]}


@app.post("/predict")
def predict_endpoint(body: PredictionRequest):
    b = bundle()
    if bool(body.image_base64) == body.fetch_satellite:
        raise HTTPException(422, "Choose exactly one image source: uploaded image or satellite fetch.")
    try:
        if body.fetch_satellite:
            lat, lon = float(body.attributes["lat"]), float(body.attributes["long"])
            image = fetch_image(lat, lon)
        else:
            image = base64.b64decode(body.image_base64, validate=True)
        value = predict(b, body.attributes, image)
    except (ValueError, TypeError, KeyError, OSError, binascii.Error, Image.DecompressionBombError):
        raise HTTPException(422, "Invalid image or property attributes. Check required coordinates and numeric values.") from None
    except RuntimeError:
        raise HTTPException(503, "Image retrieval or model inference is unavailable.") from None
    return {"predicted_price": round(value, 2), "dataset_kind": b["report"]["dataset_kind"],
            "currency": "dataset target units", "model": b["report"]["served_model"],
            "notice": "Synthetic demonstration only" if b["report"]["dataset_kind"] == "synthetic_demo"
                      else "Research estimate; not an appraisal."}
