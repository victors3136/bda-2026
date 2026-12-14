#!/usr/bin/env bash
PROJECT_DIR="/home/cristian/Master/2026-2027/bda"
PYTHON="$PROJECT_DIR/venv/bin/python"

for script in dataIngestion.py  dataProces.py servingApi.py simulator.py; do
  gnome-terminal --tab --working-directory="$PROJECT_DIR" --title="$script" -- \
    bash -c "\"$PYTHON\" \"$script\"; exec bash"
done
