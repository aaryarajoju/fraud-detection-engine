#!/bin/sh
set -e

if [ ! -f /app/model.pkl ]; then
    echo "[entrypoint] model.pkl not found — running train.py …"
    python train.py
    echo "[entrypoint] Training complete."
else
    echo "[entrypoint] model.pkl already exists — skipping training."
fi

echo "[entrypoint] Starting Flask API …"
exec python app.py
