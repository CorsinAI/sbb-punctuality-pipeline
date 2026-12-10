"""Make the pipeline scripts importable: they are plain CLI scripts, not a package."""
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

for sub in ("src/ingestion", "src/dq", "src/cloud", "dags"):
    sys.path.insert(0, str(REPO / sub))
