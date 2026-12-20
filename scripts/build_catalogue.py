"""Genere le catalogue de metadonnees (docs/catalogue_metadonnees.md + data/reports/catalogue.json).

Fusionne le dictionnaire de donnees (governance/data_dictionary.yml : description, proprietaire, PII,
retention, source) avec l'etat REEL du lakehouse (schema, nombre de lignes, taille, derniere mise a jour
lus dans les journaux Delta). Le catalogue ne peut donc pas diverger des tables.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml
from deltalake import DeltaTable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config  # noqa: E402

DICT = config.ROOT / "governance" / "data_dictionary.yml"
OUT_MD = config.ROOT / "docs" / "catalogue_metadonnees.md"
OUT_JSON = config.REPORTS / "catalogue.json"
LAYER_ORDER = {"bronze": 0, "silver": 1, "gold": 2}


def table_stats(path: Path) -> dict:
    if not (path / "_delta_log").exists():
        return {"exists": False}
    dt = DeltaTable(str(path))
    schema = [(f.name, str(f.type)) for f in dt.schema().fields]
    files = dt.get_add_actions(flatten=True).to_pandas() if hasattr(dt, "get_add_actions") else None
    size = int(files["size_bytes"].sum()) if files is not None and len(files) else 0
    hist = dt.history(1)
    ts = hist[0].get("timestamp") if hist else None
    return {
        "exists": True,
        "rows": dt.to_pyarrow_dataset().count_rows(),
        "columns": schema,
        "size_mb": round(size / 1e6, 2),
        "version": dt.version(),
        "partitions": dt.metadata().partition_columns,
        "last_modified": datetime.fromtimestamp(ts / 1000, tz=timezone.utc).isoformat() if ts else None,
    }


def main() -> None:
    meta = yaml.safe_load(DICT.read_text(encoding="utf-8"))
    col_doc = meta.get("columns", {})
    catalog = []
    for name, info in meta["tables"].items():
        stats = table_stats(config.LAKE / name)
        catalog.append({"table": name, **info, **stats})
    catalog.sort(key=lambda t: (LAYER_ORDER.get(t["layer"], 9), t["table"]))

    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(catalog, indent=2, default=str), encoding="utf-8")

    lines = [
        "# Catalogue de metadonnees - HydroWatch",
        "",
        f"_Genere automatiquement le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC par `scripts/build_catalogue.py` "
        "(dictionnaire `governance/data_dictionary.yml` + schemas reels des tables Delta)._",
        "",
        f"**Proprietaire :** {meta['owner']}",
        "",
        "## Vue d'ensemble",
        "",
        "| Table | Couche | Lignes | Taille (Mo) | PII | Retention | MAJ |",
        "|---|---|---:|---:|---|---|---|",
    ]
    for t in catalog:
        rows = f"{t['rows']:,}" if t.get("exists") else "_absente_"
        lines.append(
            f"| `{t['table']}` | {t['layer']} | {rows} | {t.get('size_mb', '-')} | {t.get('pii')} | "
            f"{t.get('retention', '-')} | {(t.get('last_modified') or '-')[:16]} |"
        )
    lines += ["", "## Detail par table", ""]
    for t in catalog:
        lines += [
            f"### `{t['table']}`",
            "",
            f"- **Description :** {t['description']}",
            f"- **Source :** {t['source']}",
            f"- **Rafraichissement :** {t['refresh']}",
            f"- **Retention :** {t.get('retention', '-')}",
            f"- **Donnees personnelles :** {t.get('pii')}" + (f" - {t['pii_note']}" if t.get("pii_note") else ""),
        ]
        if t.get("quality"):
            lines.append(f"- **Qualite :** {t['quality']}")
        if t.get("exists"):
            lines.append(f"- **Etat :** {t['rows']:,} lignes, version Delta {t['version']}, partitions {t['partitions'] or 'aucune'}")
            lines += ["", "| Colonne | Type | Description |", "|---|---|---|"]
            for cname, ctype in t["columns"]:
                lines.append(f"| `{cname}` | {ctype} | {col_doc.get(cname, '')} |")
        else:
            lines.append("- **Etat :** table non encore materialisee")
        lines.append("")

    OUT_MD.parent.mkdir(parents=True, exist_ok=True)
    OUT_MD.write_text("\n".join(lines), encoding="utf-8")
    print(f"Catalogue : {len(catalog)} tables -> {OUT_MD}")


if __name__ == "__main__":
    main()
