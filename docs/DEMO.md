# Scénario de démonstration (≈ 10 min)

Pré-requis : `setup`, `data`, `batch` exécutés **avant** la soutenance (le batch dure ~15 min) ; `live` lancé 2–3 min avant pour
que les fenêtres temps réel soient remplies.

| # | Action | Ce qu'on montre | Message clé |
|---|---|---|---|
| 1 | Ouvrir **Kafka UI** (http://localhost:8180) → topic `hydro.sensors.raw` | Messages JSON des capteurs qui arrivent (partitionnés) | Ingestion temps réel |
| 2 | **Airflow** (http://localhost:8085) → DAG `hydrowatch_lambda_medallion` → *Graph* | Chaîne Bronze → Silver → **GE gate** → Gold → ML → catalogue | Orchestration + qualité bloquante |
| 3 | **Streamlit** (http://localhost:8511) onglet *Réseau & NRW* | Cube OLAP : eau non facturée par zone / district / jour | Gold / OLAP |
| 4 | Onglet *Qualité & gouvernance* | 29 contrôles GE OK, quarantaine par motif, catalogue | Qualité + gouvernance |
| 5 | **MLflow** (http://localhost:5010) | Runs LR / RF / GBT, métriques, modèle retenu | MLOps |
| 6 | Onglets *Fuites ML* et *Demande ML* | Scores, importance des features, prévision vs persistance | Résultats ML (avec réserve « données simulées ») |
| 7 | **Grafana** (http://localhost:3100) → *HydroWatch – Monitoring temps réel* | Débit/pression par zone, excès, latence du pipeline | Speed layer |
| 8 | `.\scripts\hydro.ps1 inject-leak Z05` | Dans Grafana, l'excès de débit de Z05 monte en ~2–3 min → alerte **WARN/CRIT** | Détection temps réel |
| 9 | Kafka UI → topic `hydro.hydro.leak_events` | Événement **Debezium** (insert MySQL) de la fuite déclarée | CDC |
| 10 | `.\scripts\hydro.ps1 batch` (ou *Trigger DAG*) | Après le prochain batch, la fuite apparaît en `origin=cdc` dans Silver | Réconciliation Lambda |
| 11 | `python scripts/rgpd_forget_technician.py "<Nom>" --apply` | Effacement RGPD MySQL + Bronze + Silver | Gouvernance |

## Points d'attention pendant la démo

* L'horloge simulée avance de 1 min toutes les 5 s (producteur `--interval 5`) : une fuite dure quelques minutes réelles.
* Si Docker manque de mémoire (Spark UI inaccessible, jobs qui s'arrêtent), allouer plus de RAM à WSL (`.wslconfig`, `memory=10GB`).
* Remise à zéro de la voie speed entre deux répétitions : `.\scripts\hydro.ps1 reset-stream` puis `live`.

## Questions probables du jury

* *Pourquoi Lambda ?* → `docs/architecture.md` §2.
* *Vos scores ML sont élevés, pourquoi ?* → données simulées, signal propre ; la rigueur porte sur le protocole (split temporel, maturité 72 h, test unique).
* *Que se passe-t-il si les données sont mauvaises ?* → GE bloque la promotion, Silver reste sur la version précédente (`silver_prev`).
* *RGPD ?* → `governance/registre_traitements.md`, script d'effacement, pseudonymisation dès Silver.
