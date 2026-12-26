"""Fetch satellite tiles with a user-supplied public token and bounded retries."""
from __future__ import annotations
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from .features import read_image, MAX_IMAGE_BYTES


def fetch_image(lat: float, lon: float, zoom: int = 18) -> bytes:
    if not (-85 <= lat <= 85 and -180 <= lon <= 180 and 0 <= zoom <= 22):
        raise ValueError("Invalid coordinates or zoom.")
    token = os.environ.get("MAPBOX_TOKEN")
    if not token:
        raise RuntimeError("Set MAPBOX_TOKEN in your environment first.")
    base = f"https://api.mapbox.com/styles/v1/mapbox/satellite-v9/static/{lon},{lat},{zoom}/224x224"
    url = base + "?" + urlencode({"access_token": token})
    for attempt in range(3):
        try:
            req = Request(url, headers={"User-Agent": "property-valuation-research/2.0"})
            with urlopen(req, timeout=20) as response:
                raw = response.read(MAX_IMAGE_BYTES + 1)
            read_image(raw)
            return raw
        except HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise RuntimeError(f"Mapbox returned HTTP {exc.code}. Check token, limits and permissions.") from None
        except (URLError, TimeoutError):
            if attempt == 2:
                raise RuntimeError("Mapbox could not be reached.") from None
        time.sleep(2 ** attempt)
    raise RuntimeError("Mapbox request failed.")


def fetch_dataset(frame, folder: Path, workers=3, zoom=18):
    if not os.environ.get("MAPBOX_TOKEN"):
        raise RuntimeError("Set MAPBOX_TOKEN in your environment before fetching images.")
    folder.mkdir(parents=True, exist_ok=True)
    def one(row):
        path = folder / f"{row.id}.png"
        if path.exists():
            try:
                read_image(path)
                return "cached"
            except Exception:
                pass
        try:
            raw = fetch_image(float(row.lat), float(row.long), zoom)
            im = read_image(raw)
            tmp = path.with_suffix(".tmp")
            im.save(tmp, format="PNG")
            tmp.replace(path)
            return "fetched"
        except (ValueError, RuntimeError, OSError):
            return "failed"
    with ThreadPoolExecutor(max_workers=min(8, max(1, workers))) as pool:
        results = list(pool.map(one, frame.itertuples(index=False)))
    return {s: results.count(s) for s in ("cached", "fetched", "failed")}
