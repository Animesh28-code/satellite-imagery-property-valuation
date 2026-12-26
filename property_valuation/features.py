"""Shared training/inference feature contract."""
from __future__ import annotations
from io import BytesIO
from pathlib import Path
from functools import lru_cache
import numpy as np
import pandas as pd
from PIL import Image, ImageOps

NUMERIC = ("bedrooms", "bathrooms", "sqft_living", "sqft_lot", "floors",
           "waterfront", "view", "condition", "grade", "sqft_above",
           "sqft_basement", "yr_built", "yr_renovated", "lat", "long",
           "sqft_living15", "sqft_lot15")
CATEGORICAL = ("zipcode",)
MAX_IMAGE_BYTES = 5 * 1024 * 1024
Image.MAX_IMAGE_PIXELS = 16_000_000


def read_image(source: Path | bytes) -> Image.Image:
    if isinstance(source, bytes):
        if len(source) > MAX_IMAGE_BYTES:
            raise ValueError("Image exceeds 5 MiB.")
        stream = BytesIO(source)
    else:
        if source.stat().st_size > MAX_IMAGE_BYTES:
            raise ValueError("Image exceeds 5 MiB.")
        stream = source
    with Image.open(stream) as im:
        if im.width * im.height > Image.MAX_IMAGE_PIXELS:
            raise ValueError("Image exceeds maximum pixel count.")
        return ImageOps.exif_transpose(im).convert("RGB")


@lru_cache(maxsize=1)
def resnet_model():
    import torch
    from torchvision.models import resnet18, ResNet18_Weights
    from torchvision import transforms
    weights = ResNet18_Weights.DEFAULT
    model = resnet18(weights=weights)
    model.fc = torch.nn.Identity()
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = model.to(device).eval()
    transform = transforms.Compose([
        transforms.Resize((224, 224)), transforms.ToTensor(),
        transforms.Normalize(mean=[.485, .456, .406], std=[.229, .224, .225])
    ])
    return model, transform, device


def image_embedding(image: Image.Image, encoder: str) -> np.ndarray:
    if encoder == "demo":
        # Deliberately lightweight synthetic-test encoder; never a ResNet result.
        return np.asarray(image.resize((12, 12)), dtype=np.float32).ravel() / 255
    if encoder != "resnet18":
        raise ValueError(f"Unknown encoder: {encoder}")
    import torch
    model, transform, device = resnet_model()
    with torch.inference_mode():
        return model(transform(image).unsqueeze(0).to(device)).cpu().numpy().reshape(-1)


def make_tabular(frame: pd.DataFrame, numeric: list[str], categorical: list[str]) -> pd.DataFrame:
    data = {}
    for name in numeric:
        values = frame[name] if name in frame else pd.Series(np.nan, index=frame.index)
        data[name] = pd.to_numeric(values, errors="coerce").replace([np.inf, -np.inf], np.nan)
    for name in categorical:
        values = frame[name] if name in frame else pd.Series(np.nan, index=frame.index)
        # Normalize spreadsheet numeric ZIPs consistently (98101 vs 98101.0).
        data[name] = values.map(lambda x: np.nan if pd.isna(x) or str(x).strip() == ""
                                else str(x).strip().removesuffix(".0"))
    return pd.DataFrame(data, index=frame.index)


def fused_frame(tabular: pd.DataFrame, embeddings: np.ndarray) -> pd.DataFrame:
    if len(tabular) != len(embeddings):
        raise ValueError("Tabular rows and images must be aligned one-to-one.")
    if embeddings.ndim != 2 or not np.isfinite(embeddings).all():
        raise ValueError("Invalid image embeddings.")
    image = pd.DataFrame(embeddings, columns=[f"image_{i}" for i in range(embeddings.shape[1])])
    return pd.concat([tabular.reset_index(drop=True), image], axis=1)
