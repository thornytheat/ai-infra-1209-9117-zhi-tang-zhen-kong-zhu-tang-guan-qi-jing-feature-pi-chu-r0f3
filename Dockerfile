FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    SUGAR_PAN_DB_PATH=/app/data/sugar_pan_state.sqlite \
    SUGAR_PAN_POLICY_PATH=/app/configs/vacuum_pan_policy.json \
    SUGAR_PAN_SEED_PATH=/app/configs/brix_contract_seed.json

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src

RUN mkdir -p /app/data

COPY tests ./tests
EXPOSE 8000

CMD ["python3", "-m", "sugar_pan_feats.server", "--host", "0.0.0.0", "--port", "8000"]
