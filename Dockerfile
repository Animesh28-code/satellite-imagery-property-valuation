FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements-core.txt ./
RUN pip install --no-cache-dir -r requirements-core.txt 'streamlit>=1.35,<2'
ARG INSTALL_RESNET=false
RUN if [ "$INSTALL_RESNET" = "true" ]; then \
    pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch torchvision; \
    fi
COPY property_valuation ./property_valuation
COPY app.py data_fetcher.py ./
EXPOSE 8000 8501
CMD ["python", "-m", "uvicorn", "property_valuation.api:app", "--host", "0.0.0.0", "--port", "8000"]
