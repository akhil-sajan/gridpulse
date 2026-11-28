"""GridPulse data dictionary (P7.2), generated from the dbt YAML.

    python -m src.utils.data_dictionary --write           # docs/data_dictionary.md
    python -m src.utils.data_dictionary --check           # CI: up to date, nothing undocumented
    python -m src.utils.data_dictionary --catalog dbt/target   # CI: every real column described

The dbt YAML is the single place where tables and columns are described. dbt pushes the
descriptions into Unity Catalog (``persist_docs``) and into the docs site; this module turns
them into a Markdown page, and checks the real columns (``catalog.json`` from
``dbt docs generate``) against them so that a new column can't stay undocumented.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
MODELS_DIR = ROOT / "dbt" / "models"
OUTPUT = ROOT / "docs" / "data_dictionary.md"
DOCS_SITE = "https://akhil-sajan.github.io/gridpulse/"
# dbt model folder -> Unity Catalog schema (dbt_project.yml)
SCHEMA_OF_FOLDER = {
    "marts": "gold",
    "ml": "ml",
    "ops": "ops",
    "intermediate": "staging",
    "staging": "staging",
}
SCHEMA_ORDER = ["gold", "ml", "ops", "staging"]
SCHEMA_INTRO = {
    "gold": "Star schema and answer tables for the dashboard, Genie and analysts.",
    "ml": "Feature tables for the solar forecast.",
    "ops": "Reports about the platform itself.",
    "staging": "dbt building blocks over silver: renamed, filtered, not for end users.",
}
# The catalog check covers the schemas end users and Genie read.
CHECKED_SCHEMAS = {"gold", "ml"}


def _test_names(entries) -> list[str]:
    names = []
    for t in entries or []:
        name = t if isinstance(t, str) else next(iter(t))
        names.append(name.split(".")[-1].replace("expect_column_values_to_be_", ""))
    return names


def load(models_dir: Path = MODELS_DIR) -> list[dict]:
    """Tables with their schema, description, owner and columns, from the dbt YAML."""
    tables = []
    for path in sorted(models_dir.glob("**/*.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        folder = path.relative_to(models_dir).parts[0]
        for m in data.get("models") or []:
            tables.append(
                {
                    "schema": SCHEMA_OF_FOLDER[folder],
                    "name": m["name"],
                    "built_by": "dbt",
                    "description": " ".join(str(m.get("description") or "").split()),
                    "tests": _test_names(m.get("data_tests")),
                    "columns": [
                        {
                            "name": c["name"],
                            "description": " ".join(str(c.get("description") or "").split()),
                            "tests": _test_names(c.get("data_tests")),
                        }
                        for c in m.get("columns") or []
                    ],
                }
            )
        for s in data.get("sources") or []:
            if s["name"] != "lakeflow_gold":
                continue
            for t in s.get("tables") or []:
                tables.append(
                    {
                        "schema": "gold",
                        "name": t["name"],
                        "built_by": "Lakeflow pipeline / job",
                        "description": " ".join(str(t.get("description") or "").split()),
                        "tests": [],
                        "columns": [
                            {
                                "name": c["name"],
                                "description": " ".join(str(c.get("description") or "").split()),
                                "tests": [],
                            }
                            for c in t.get("columns") or []
                        ],
                    }
                )
    order = {s: i for i, s in enumerate(SCHEMA_ORDER)}
    return sorted(tables, key=lambda t: (order[t["schema"]], t["name"]))


def undocumented(tables: list[dict]) -> list[str]:
    """Tables or columns without a description, and tables without columns."""
    gaps = []
    for t in tables:
        full = f"{t['schema']}.{t['name']}"
        if not t["description"]:
            gaps.append(f"{full}: no table description")
        if not t["columns"]:
            gaps.append(f"{full}: no columns listed")
        gaps += [f"{full}.{c['name']}" for c in t["columns"] if not c["description"]]
    return gaps


def _cell(text: str) -> str:
    return text.replace("|", "\\|")


def render(tables: list[dict]) -> str:
    n_cols = sum(len(t["columns"]) for t in tables)
    out = [
        "# GridPulse data dictionary",
        "",
        f"Every table and column that dbt builds or documents: {len(tables)} tables, "
        f"{n_cols} columns. Generated from the dbt YAML by `python -m src.utils.data_dictionary "
        "--write`; do not edit by hand. The same descriptions are in Unity Catalog (table and "
        f"column comments, which Genie reads) and on the [dbt docs site]({DOCS_SITE}) with "
        "lineage and SQL.",
        "",
        "Catalogs: `gridpulse_dev`, `gridpulse_prod`. Times are UTC unless a column says local "
        "(Europe/Berlin). Energy in MWh per interval, prices in EUR/MWh.",
        "",
    ]
    for schema in SCHEMA_ORDER:
        in_schema = [t for t in tables if t["schema"] == schema]
        if not in_schema:
            continue
        out += [f"- **{schema}**: " + ", ".join(f"[{t['name']}](#{t['name']})" for t in in_schema)]
    for schema in SCHEMA_ORDER:
        in_schema = [t for t in tables if t["schema"] == schema]
        if not in_schema:
            continue
        out += ["", f"## {schema}", "", SCHEMA_INTRO[schema]]
        for t in in_schema:
            out += ["", f"### {t['name']}", "", t["description"], ""]
            meta = f"`{schema}.{t['name']}` · built by {t['built_by']}"
            if t["tests"]:
                meta += " · table tests: " + ", ".join(t["tests"])
            out += [meta, "", "| Column | Description | Tests |", "|---|---|---|"]
            out += [
                f"| `{c['name']}` | {_cell(c['description'])} | {', '.join(c['tests'])} |"
                for c in t["columns"]
            ]
    return "\n".join(out) + "\n"


def catalog_gaps(manifest: dict, catalog: dict, schemas=CHECKED_SCHEMAS) -> list[str]:
    """Columns that exist in Unity Catalog (catalog.json) but have no description in dbt."""
    described: dict[str, dict[str, str]] = {}
    for node in [*manifest.get("nodes", {}).values(), *manifest.get("sources", {}).values()]:
        described[node["unique_id"]] = {
            name.lower(): col.get("description") or "" for name, col in node["columns"].items()
        }
    gaps = []
    for uid, entry in [*catalog.get("nodes", {}).items(), *catalog.get("sources", {}).items()]:
        meta = entry["metadata"]
        schema = meta["schema"].removeprefix("ci_")
        if schema not in schemas or not uid.startswith(("model.", "source.")):
            continue
        docs = described.get(uid, {})
        for col in entry["columns"]:
            if not docs.get(col.lower()):
                gaps.append(f"{schema}.{meta['name']}.{col}")
    return sorted(gaps)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--write", action="store_true", help="write docs/data_dictionary.md")
    ap.add_argument("--check", action="store_true", help="fail if stale or undocumented")
    ap.add_argument("--catalog", type=Path, help="dbt target dir with manifest + catalog")
    args = ap.parse_args(argv)
    tables = load()
    problems = undocumented(tables)
    text = render(tables)
    if args.write:
        OUTPUT.write_text(text, encoding="utf-8")
        print(f"wrote {OUTPUT.relative_to(ROOT)}: {len(tables)} tables")
    if args.check and OUTPUT.read_text(encoding="utf-8") != text:
        problems.append(f"{OUTPUT.relative_to(ROOT)} is out of date: run with --write")
    if args.catalog:
        manifest = json.loads((args.catalog / "manifest.json").read_text())
        catalog = json.loads((args.catalog / "catalog.json").read_text())
        gaps = catalog_gaps(manifest, catalog)
        problems += [f"undocumented column in Unity Catalog: {g}" for g in gaps]
        print(f"catalog check: {len(catalog.get('nodes', {}))} models, {len(gaps)} gaps")
    for p in problems:
        print(p, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
