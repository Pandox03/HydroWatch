"""Promeut silver_staging -> silver, uniquement si Great Expectations a valide le staging."""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hydrowatch import config  # noqa: E402


def main() -> None:
    stg, silver, prev = config.SILVER_STAGING, config.SILVER, config.LAKE / "silver_prev"
    if not (stg / "_VALIDATED").exists():
        sys.exit("Refus : le staging n'a pas ete valide par Great Expectations (marqueur _VALIDATED absent).")
    shutil.rmtree(prev, ignore_errors=True)
    if silver.exists():
        silver.rename(prev)  # conserve la version precedente (retour arriere possible)
    stg.rename(silver)
    (silver / "_VALIDATED").unlink(missing_ok=True)
    print(f"Silver promu : {silver} (version precedente conservee dans {prev.name})")


if __name__ == "__main__":
    main()
