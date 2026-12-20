"""Declenche une fuite en direct dans la simulation (demo de la soutenance).

Le producteur lit le fichier de commande au prochain tick : la fuite augmente le debit d'entree et
fait chuter la pression de la zone ; elle est declaree dans MySQL apres le delai de detection (CDC).

  python ingestion/inject_leak.py --zone Z05 --fraction 0.30 --hours 4
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--zone", required=True, help="ex. Z05")
    ap.add_argument("--fraction", type=float, default=0.25, help="fuite = fraction du debit moyen de la zone")
    ap.add_argument("--hours", type=float, default=6, help="duree avant reparation (heures simulees)")
    ap.add_argument("--detect-after-minutes", type=float, default=25)
    a = ap.parse_args()
    config.ensure_dirs()
    path = config.REFERENCE_DIR / "inject_leak.json"
    path.write_text(
        json.dumps(
            {"zone_id": a.zone, "fraction": a.fraction, "hours": a.hours, "detect_after_minutes": a.detect_after_minutes}
        ),
        encoding="utf-8",
    )
    print(f"Fuite demandee sur {a.zone} ({a.fraction:.0%} du debit moyen) -> prise en compte au prochain tick.")


if __name__ == "__main__":
    main()
