# NovaMart Retail Sales & Inventory Data Warehouse Pipeline

An end-to-end **Operational-to-Analytical (OLTP → OLAP) Data Pipeline** for **NovaMart**, a mid-sized multi-channel retail chain.

> **Status:** Step 1 in progress — repository structure, environment template, and Git branching strategy initialized.

## Repository Structure

```text
novamart-dw-pipeline/
├── docs/                  # EER & Star Schema diagrams (MySQL Workbench exports)
├── scripts/               # Synthetic data generator (with controlled anomalies)
├── sql/                   # OLTP schema, DW Star Schema, and analytical BI queries
├── src/                   # Object-Oriented Python ETL pipeline
│   └── __init__.py
├── .env.example           # Safe environment variable template
├── .gitignore             # Excludes .env, venv, __pycache__, and *.log
├── requirements.txt       # Pinned Python dependencies
└── README.md
```

## Quick Setup (Updated Each Step)

1. **Create and activate a virtual environment**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```
2. **Install dependencies**
   ```powershell
   pip install -r requirements.txt
   ```
3. **Configure environment variables**
   ```powershell
   Copy-Item .env.example .env
   ```
   Then edit `.env` with your local MySQL credentials.

## Branching Strategy

- `main` — stable release branch (protected from direct development pushes)
- `develop` — ongoing integration branch
- `feature/<topic>` — one branch per project milestone, merged into `develop` via Pull Requests
