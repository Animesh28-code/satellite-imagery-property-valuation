"""Synthetic data for smoke-testing the application without Mapbox or torch."""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd
from PIL import Image, ImageDraw


def generate(root: Path, n: int = 160, seed: int = 42):
    root.mkdir(parents=True, exist_ok=True)
    folder = root / "images"
    folder.mkdir(exist_ok=True)
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        pid = f"demo-{i:04d}"
        area = int(rng.integers(700, 3600))
        bedrooms = int(rng.integers(2, 6))
        grade = int(rng.integers(5, 10))
        vegetation = rng.uniform(0, 1)
        lat, lon = 47.2 + (i % 8) * .07, -122.5 + ((i // 8) % 7) * .07
        image = Image.new("RGB", (224, 224), (int(75 + 35 * vegetation), int(95 + 130 * vegetation), 73))
        draw = ImageDraw.Draw(image)
        draw.rectangle((0, 85, 223, 110), fill=(130, 132, 135))
        for x in range(12, 210, 44):
            draw.rectangle((x, 15, x + 22, 45), fill=(200, 164, 137))
            draw.rectangle((x, 150, x + 25, 182), fill=(180, 180, 175))
        image.save(folder / (pid + ".png"))
        price = 55_000 + 155 * area + 28_000 * grade + 180_000 * vegetation + rng.normal(0, 22_000)
        rows.append(dict(id=pid, price=round(price, 2), bedrooms=bedrooms, bathrooms=2,
                         sqft_living=area, floors=1, grade=grade, condition=3,
                         lat=lat, long=lon, zipcode=str(98000 + i % 8)))
    pd.DataFrame(rows).to_csv(root / "housing.csv", index=False)
    (root / "SYNTHETIC.txt").write_text("Generated data and illustrated images. Not real property valuations.\n")
    return root / "housing.csv", folder


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="demo")
    p.add_argument("--rows", type=int, default=160)
    a = p.parse_args()
    generate(Path(a.output), a.rows)
