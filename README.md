# HydroWatch

**Plateforme Big Data intelligente de surveillance des réseaux hydrauliques, de détection des fuites et de prédiction de la demande en eau.**

Projet du module *Processus décisionnel Big Data* — EMSI 2026-2027.
Équipe : Imad Guidouh · Zakaria Bejgana · Ayoub Zini.

HydroWatch ingère des mesures de capteurs de 20 zones de distribution d'eau (DMA) en **batch** et en **temps réel**, les nettoie
et les valide (Silver), calcule des indicateurs et des features (Gold), entraîne deux modèles ML (détection de fuites, prévision de
la demande) suivis dans MLflow, et expose le tout dans Grafana (temps réel) et Streamlit (analytique).

```
                    ┌───────── BATCH LAYER (Airflow, @daily) ──────────┐
 SCADA (CSV/Parquet)│ Bronze batch ─┐                                  │
 MySQL (CDC) ───────┤ Bronze CDC  ──┼─► Silver ─► GE (gate) ─► Gold ─► ML (MLflow)
                    └───────────────┘     ▲   quarantaine       │          │
 Capteurs ─► Kafka ─► Spark Streaming ────┘ (réconciliation)     ├─► Streamlit (analytique)
              │            │                                     │
              │            └─► MySQL rt_zone_metrics ─► Grafana (temps réel, alertes)
              └─► Bronze stream (Delta)
```
Détails et justification (Lambda vs Kappa) : [`docs/architecture.md`](docs/architecture.md).

## Démarrage rapide (Windows / Docker Desktop)

**Prérequis** : Docker Desktop (WSL2) avec **≥ 8 Go de RAM** alloués (10 Go recommandés : Spark batch + speed layer + Kafka + MySQL
tournent ensemble), ~10 Go de disque, ports libres : 3100, 3310, 4140, 5010, 8085, 8180, 8183, 8511, 29192.

```powershell
git clone https://github.com/Pandox03/HydroWatch.git ; cd HydroWatch
.\scripts\hydro.ps1 setup            # construit l'image jobs (Spark+Delta+GE+MLflow) puis démarre le socle   (~10 min la 1re fois)
.\scripts\hydro.ps1 data             # génère 30 jours d'historique synthétique (~4,5 M mesures) + charge le référentiel MySQL
.\scripts\hydro.ps1 batch            # Bronze → Silver → Great Expectations → Gold → ML          (~15 min)  (ou DAG Airflow)
.\scripts\hydro.ps1 live             # Debezium CDC + speed layer Spark Streaming + producteur temps réel
.\scripts\hydro.ps1 inject-leak Z05  # démo : déclenche une fuite en direct
```
Sous Linux/macOS, les mêmes commandes s'exécutent avec `docker compose` (voir `scripts/hydro.ps1`, chaque étape est un
`docker compose --profile tools run --rm jobs python <script>`).

| Service | URL | Identifiants |
|---|---|---|
| Dashboard Streamlit (analytique + temps réel) | http://localhost:8511 | — |
| Grafana (monitoring temps réel, alertes) | http://localhost:3100 | admin / admin |
| Airflow (DAG `hydrowatch_lambda_medallion`) | http://localhost:8085 | admin / admin |
| MLflow (expériences, modèles) | http://localhost:5010 | — |
| Kafka UI (topics, CDC) | http://localhost:8180 | — |
| Kafka Connect (Debezium) | http://localhost:8183 | — |
| Spark UI (speed layer) | http://localhost:4140 | — |
| MySQL | `localhost:3310` | `hydro_app` / `hydro_app_pw` (cf. `.env`) |

Le scénario de démonstration complet est dans [`docs/DEMO.md`](docs/DEMO.md).

## Les données (synthétiques, simulées par la physique du réseau)

Aucun jeu de données réel de réseau d'eau n'étant public à cette échelle, le générateur (`hydrowatch/network.py`,
`hydrowatch/simulator.py`) simule un réseau de **20 DMA, 106 capteurs** (débit entrant, débit facturé, 3 pressions par zone,
niveau de réservoir, température), à **1 mesure/capteur/minute**, avec :
profils de consommation journalier/hebdomadaire/saisonnier, fuites (Poisson, progressives ou brutales) qui augmentent le débit
d'entrée et abaissent la pression, et **imperfections réalistes** (valeurs manquantes, pics, code d'erreur `-999`, doublons, pannes).
La **vérité terrain** des fuites n'est jamais exposée aux jobs : seules les fuites *déclarées* par les opérateurs (MySQL → CDC)
servent d'étiquettes, avec un délai de détection réaliste.

Volumes pour `--days 30` : ≈ 4,55 M mesures batch (Bronze) → 4,55 M Silver après 13,6 k doublons supprimés et 3,5 k lignes mises en quarantaine.

## Contenu du dépôt

| Dossier | Rôle |
|---|---|
| `hydrowatch/` | Bibliothèque commune : config, simulateur, qualité (`reject_reason`), accès Delta/MySQL, tracking MLflow |
| `ingestion/` | Génération de l'historique, producteur Kafka temps réel, injection de fuite, connecteur Debezium |
| `spark/jobs/` | `01-02` Bronze, `03` Silver, `04` Gold (cube OLAP + features), `05-06` ML, `10` speed layer |
| `ge/` | Validation Great Expectations de Silver (gate de qualité) |
| `airflow/dags/` | DAG d'orchestration batch |
| `grafana/`, `dashboard/` | Dashboard temps réel (provisionné) et application Streamlit |
| `governance/` | Dictionnaire de données, registre des traitements RGPD, sécurité |
| `scripts/` | Promotion Silver, catalogue de métadonnées, effacement RGPD, helper `hydro.ps1` |
| `docs/` | Architecture, scénario de démo, catalogue généré |
| `tests/` | Tests unitaires du simulateur (`.\scripts\hydro.ps1 test`) |

## Choix techniques et écarts assumés

* **Lambda + medallion** (Bronze/Silver/Gold sur Delta Lake). Kappa écarté : rejouer tout l'historique dans Kafka coûterait trop
  cher pour un laboratoire Docker ; la réconciliation batch/stream se fait dans Silver (priorité `batch_scada` > `stream_kafka`).
* **Pas de MinIO/S3** : le lakehouse Delta est sur un volume Docker nommé partagé entre les conteneurs (plus simple et plus rapide
  sous Windows). Passer à S3/MinIO ne demande que de changer les chemins dans `hydrowatch/config.py` et la config Spark.
* **Spark en mode local** (1 conteneur) : suffisant pour ~5 M de lignes ; la même base de code tourne sur un cluster.
* **Airflow en SequentialExecutor/SQLite** : adapté à un TP ; en production, Postgres + CeleryExecutor/KubernetesExecutor.
* **Scores ML très élevés** (AUC-PR ≈ 0,97 sur fuites, MAE réduite de ≈ 89 % vs persistance sur la demande) : normal sur des
  données simulées où le signal est propre ; ils **ne préjugent pas** des performances sur un vrai réseau. La méthodologie
  (découpage temporel, maturité des étiquettes 72 h, sélection sur validation, un seul passage sur le test) est, elle, celle d'un cas réel.
* Mots de passe du dépôt = valeurs de **dev** (`.env.example`) ; voir [`governance/securite.md`](governance/securite.md) pour la cible de production.

## Qualité, gouvernance, RGPD

* 29 contrôles Great Expectations bloquent la promotion de Silver en cas d'échec (`ge/validate_silver.py`).
* Données personnelles (nom du technicien, adresse d'intervention) : pseudonymisées/supprimées dès Silver, moindre privilège MySQL,
  droit à l'effacement : `python scripts/rgpd_forget_technician.py "<Nom>" --apply`.
* Catalogue de métadonnées généré : [`docs/catalogue_metadonnees.md`](docs/catalogue_metadonnees.md) (source : `governance/data_dictionary.yml`).

## Arrêt / remise à zéro

```powershell
.\scripts\hydro.ps1 down      # arrête les conteneurs, conserve les données
.\scripts\hydro.ps1 reset     # arrête et supprime volumes et données
```
