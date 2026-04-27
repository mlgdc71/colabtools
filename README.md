HSC Stats Pipeline — Optimised

This folder contains an improved, script-based pipeline for:
- robust CSV parsing
- safe URL generation
- concurrent, retrying PDF downloads
- in-memory PDF page filtering (by phrase, e.g. "School 2024")
- table extraction and subject-score aggregation

Quick start

1. Create a virtualenv (recommended) and install requirements:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

2. Run the pipeline script from the `colabtools` folder:

```bash
python hsc_stats_pipeline.py
```

Notes
- `camelot` requires additional system deps (Ghostscript, TK); if you don't need it, the pipeline falls back to `pdfplumber`.
- The script writes outputs under `work/` (downloads, filtered, outputs).
- If you want the original notebook updated to call the new pipeline, I can add that as a follow-up.
