"""Tests de structure du dépôt (pas de logique métier)."""
import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DIRS = [
    "contracts", "ingestion", "replay", "lakehouse", "lakehouse/bronze", "lakehouse/silver",
    "lakehouse/gold", "ml", "optimization", "streaming", "dashboard", "airflow/dags",
    "tests", "docs", "notebooks", "scripts", "data", "reference",
]


@pytest.mark.parametrize("d", DIRS)
def test_each_folder_has_readme(d):
    assert (ROOT / d / "README.md").is_file()


def test_requirements_are_pinned():
    lines = [l.split("#")[0].strip() for l in (ROOT / "requirements.txt").read_text().splitlines()]
    reqs = [l for l in lines if l]
    assert reqs, "requirements.txt vide"
    for r in reqs:
        assert re.fullmatch(r"[A-Za-z0-9_.\-]+==[0-9][A-Za-z0-9.]*", r), f"version non figée : {r}"


def test_hello_dag_is_declared():
    tree = ast.parse((ROOT / "airflow/dags/hello_bikeflow.py").read_text())
    ids = [kw.value.value for node in ast.walk(tree) if isinstance(node, ast.Call)
           for kw in node.keywords if kw.arg == "dag_id"]
    assert ids == ["hello_bikeflow"]


def test_env_example_has_no_real_secret():
    text = (ROOT / ".env.example").read_text()
    for line in text.splitlines():
        if re.match(r"\w*(PASSWORD|SECRET|TOKEN)\w*=", line):
            assert "change-me" in line, line
