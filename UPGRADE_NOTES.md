# Upgrade notes

## Integrate into your existing GitHub repository

1. Back up your local project (especially your `data/`, `images/` and any trained models).
2. Extract the delivered ZIP to a separate directory.
3. In your existing cloned repository, create a branch with `git switch -c upgrade/multimodal-pipeline`.
4. Copy the contents of the extracted top-level project folder into the clone, including hidden files such as `.github/`, `.gitignore` and `.env.example`. Do not copy over your raw data with generated examples.
5. The original notebooks and fetcher are preserved in `legacy/`. Once the new pipeline works, you may remove redundant root copies of the notebooks in your clone.
6. Run the demo and tests in the README before staging files. Review `git status` and `git diff` to ensure no data, tokens, model files or personal records are staged.
7. Commit changes with a descriptive message and push the new branch. Open a pull request to your own main branch.

Do not upload the ZIP itself as the source repository. Upload its extracted contents. Preserve your Git history and give appropriate credit for the upgrade. Use the training outputs only after you can reproduce and explain them.

## Verification performed in this upgrade

- Compiled the new Python code.
- Trained four comparison models using 160 generated demo rows and images (125 training rows, 35 validation rows).
- Verified that holdout geographic groups do not overlap and PCA only sees training rows.
- Ran nine automated tests successfully against the installed Python/scikit-learn/FastAPI environment.
- Exercised the JSON API through FastAPI's test client and produced 160 batch predictions.
- Checked the downloaded source for the previously hardcoded Mapbox token pattern and redacted it.

## Remaining verification

The actual housing data, original satellite images and ResNet weights were not available to the execution environment. Real-data training, optional MLflow/XGBoost, actual Mapbox requests, Streamlit rendering and Docker image builds were not executed. The provided code supports those workflows, but the updated real benchmark and hosted deployment remain to be verified. No changes were pushed to your original repository.

## Suggested resume text after rerunning and understanding the pipeline

**Satellite Imagery-Based Property Valuation** | Python, PyTorch, Scikit-learn, FastAPI, MLflow

- Implemented a multimodal property valuation workflow using ResNet18 satellite image embeddings and structured housing attributes.
- Developed a shared geographic holdout benchmark for tabular, image-only and fused models, with training-fold PCA and preprocessing.
- Built a model inference API and interactive dashboard, with automated pipeline and endpoint tests.

Add metrics only after obtaining new real-data results. Include only the implementation elements you have reviewed and can explain independently.
