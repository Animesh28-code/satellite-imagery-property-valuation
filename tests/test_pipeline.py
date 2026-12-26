import base64
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import numpy as np
import pandas as pd
from fastapi.testclient import TestClient
from property_valuation.data import load_table
from property_valuation.demo_data import generate
from property_valuation.features import make_tabular, fused_frame
from property_valuation.train import train
from property_valuation.inference import load_bundle
from property_valuation.api import app


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        cls.table, cls.images = generate(cls.root / "demo", n=90)
        cls.out = cls.root / "artifacts"
        cls.report = train(cls.table, cls.images, cls.out, encoder="demo", demo=True, trees=8)
        cls.bundle = load_bundle(cls.out / "model.joblib")
        cls.sample = (cls.images / "demo-0000.png").read_bytes()

    @classmethod
    def tearDownClass(cls):
        load_bundle.cache_clear()
        cls.temp.cleanup()

    def test_validation_groups_do_not_overlap(self):
        split = pd.read_csv(self.out / "split.csv")
        tr = split[split.split == "train"]
        va = split[split.split == "validation"]
        self.assertTrue(set(tr.group).isdisjoint(va.group))
        self.assertTrue(set(tr.id).isdisjoint(va.id))
        self.assertEqual(len(split), self.report["aligned_rows"])

    def test_pca_learned_only_training_rows(self):
        pca = self.bundle["model"].named_steps["features"].named_transformers_["image"]
        self.assertEqual(pca.n_samples_, self.report["train_rows"])
        self.assertEqual(pca.n_components_, self.report["pca_components"])

    def test_benchmark_has_all_models(self):
        self.assertEqual(set(self.report["metrics"]), {"tabular_only", "image_only", "fusion_raw", "fusion_pca"})
        self.assertEqual(self.report["dataset_kind"], "synthetic_demo")
        for metrics in self.report["metrics"].values():
            self.assertTrue(all(np.isfinite(v) for v in metrics.values()))
        self.assertEqual(json.loads((self.out / "metrics.json").read_text()), self.report)

    def test_deduplicate_and_invalid_id(self):
        table = pd.read_csv(self.table).iloc[:3]
        duplicate = table.iloc[[0]].copy()
        invalid = table.iloc[[1]].copy()
        invalid["id"] = "../secret"
        path = self.root / "dirty.csv"
        pd.concat([table, duplicate, invalid]).to_csv(path, index=False)
        clean, info = load_table(path)
        self.assertEqual(len(clean), 3)
        self.assertEqual(info["duplicate_rows_removed"], 1)
        self.assertEqual(info["invalid_rows"], 1)

    def test_fusion_checks_alignment(self):
        with self.assertRaises(ValueError):
            fused_frame(pd.DataFrame({"x": [1]}), np.ones((2, 4)))

    def test_zip_normalization(self):
        frame = make_tabular(pd.DataFrame({"zipcode": [98101.0, "98101", None]}), [], ["zipcode"])
        self.assertEqual(frame.zipcode.iloc[0], frame.zipcode.iloc[1])
        self.assertTrue(pd.isna(frame.zipcode.iloc[2]))

    def test_api_prediction_and_metadata(self):
        with patch.dict(os.environ, {"MODEL_PATH": str(self.out / "model.joblib")}):
            client = TestClient(app)
            self.assertEqual(client.get("/health").status_code, 200)
            metadata = client.get("/metadata").json()
            self.assertEqual(metadata["report"]["dataset_kind"], "synthetic_demo")
            response = client.post("/predict", json={"attributes": metadata["defaults"],
                            "image_base64": base64.b64encode(self.sample).decode()})
            self.assertEqual(response.status_code, 200, response.text)
            self.assertGreater(response.json()["predicted_price"], 0)
            self.assertEqual(response.json()["dataset_kind"], "synthetic_demo")

    def test_api_validation(self):
        with patch.dict(os.environ, {"MODEL_PATH": str(self.out / "model.joblib")}):
            client = TestClient(app)
            for payload in [
                {"attributes": {"sqft_living": 1000}},
                {"attributes": {"sqft_living": 1000}, "image_base64": "not base64!"},
                {"attributes": {"lat": "bad"}, "fetch_satellite": True},
                {"attributes": {"sqft_living": "bad"}, "image_base64": base64.b64encode(self.sample).decode()},
                {"attributes": {"sqft_living": 1000}, "image_base64": base64.b64encode(self.sample).decode(), "fetch_satellite": True},
            ]:
                self.assertEqual(client.post("/predict", json=payload).status_code, 422)

    def test_missing_model_returns_503(self):
        with patch.dict(os.environ, {"MODEL_PATH": str(self.root / "missing.joblib")}):
            self.assertEqual(TestClient(app).get("/health").status_code, 503)


if __name__ == "__main__":
    unittest.main()
