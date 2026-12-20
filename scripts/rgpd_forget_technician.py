"""RGPD - droit a l'effacement d'un technicien d'intervention (article 17).

Efface / anonymise toute trace d'un technicien :
  1. MySQL  `leak_events`           : nom -> '[EFFACE]', adresse d'intervention -> NULL
  2. Bronze `ref_leak_events_batch` : nom -> '[EFFACE]', adresse -> NULL
  3. Bronze `cdc_leak_events`       : nom remplace dans l'enveloppe Debezium brute
  4. Silver `leak_events`           : `technician_id` (pseudonyme) -> NULL

Le topic Kafka conserve l'evenement jusqu'a l'expiration de la retention (7 jours, cf. governance/securite.md).

Usage (dans le conteneur) :
    python scripts/rgpd_forget_technician.py "Mehdi Idrissi"            # dry-run (comptage seulement)
    python scripts/rgpd_forget_technician.py "Mehdi Idrissi" --apply
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from deltalake import DeltaTable  # noqa: E402

from hydrowatch import config, mysql_io  # noqa: E402

ERASED = "[EFFACE]"


def pseudonym(name: str) -> str:
    """Meme calcul que spark/jobs/03_silver.py : substring(sha2(sel || nom, 256), 1, 16)."""
    return hashlib.sha256((config.PSEUDO_SALT + name).encode("utf-8")).hexdigest()[:16]


def sql_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def delta_count(path: Path, count_key: str) -> int:
    """Compte les lignes concernees ('colonne::valeur'; sous-chaine pour l'enveloppe CDC brute)."""
    import pyarrow.compute as pc

    if not (path / "_delta_log").exists():
        return 0
    col, value = count_key.split("::", 1)
    flt = pc.match_substring(pc.field(col), value) if path.name == "cdc_leak_events" else pc.field(col) == value
    return DeltaTable(str(path)).to_pyarrow_dataset().count_rows(filter=flt)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("technician", help="nom complet exact du technicien (ex. 'Mehdi Idrissi')")
    ap.add_argument("--apply", action="store_true", help="applique l'effacement (sinon : dry-run)")
    args = ap.parse_args()

    name = args.technician.strip()
    pid = pseudonym(name)
    mode = "APPLY" if args.apply else "DRY-RUN"
    report: dict = {"mode": mode, "pseudonym": pid, "at": datetime.now(timezone.utc).isoformat()}

    # 1. MySQL
    with mysql_io.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM leak_events WHERE technician_name = %s", (name,))
        report["mysql_rows"] = cur.fetchone()[0]
        if args.apply and report["mysql_rows"]:
            cur.execute(
                "UPDATE leak_events SET technician_name = %s, intervention_address = NULL WHERE technician_name = %s",
                (ERASED, name),
            )

    # 2-4. Lakehouse (delta-rs, sans Spark)
    targets = [
        ("bronze_ref_leak_events_batch", config.BRONZE / "ref_leak_events_batch", "technician_name::" + name,
         {"technician_name": sql_lit(ERASED), "intervention_address": "NULL"}, f"technician_name = {sql_lit(name)}"),
        ("bronze_cdc_leak_events", config.BRONZE / "cdc_leak_events", "_raw_payload::" + name,
         {"_raw_payload": f"replace(_raw_payload, {sql_lit(name)}, {sql_lit(ERASED)})"},
         f"_raw_payload LIKE {sql_lit('%' + name + '%')}"),
        ("silver_leak_events", config.SILVER / "leak_events", "technician_id::" + pid,
         {"technician_id": "NULL"}, f"technician_id = {sql_lit(pid)}"),
    ]
    for label, path, count_key, updates, predicate in targets:
        try:
            report[label + "_rows"] = delta_count(path, count_key)
            if args.apply and report[label + "_rows"]:
                DeltaTable(str(path)).update(updates=updates, predicate=predicate)
        except Exception as exc:  # table absente ou colonne inexistante : on le signale sans bloquer
            report[label + "_rows"] = f"erreur: {type(exc).__name__}: {exc}"

    config.REPORTS.mkdir(parents=True, exist_ok=True)
    log = config.REPORTS / "rgpd_erasure_log.jsonl"
    if args.apply:  # le journal ne contient jamais le nom, seulement le pseudonyme
        with log.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(report, ensure_ascii=False) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if not args.apply:
        print("\nDry-run : relancer avec --apply pour effacer.")


if __name__ == "__main__":
    main()
