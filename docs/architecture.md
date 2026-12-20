# Architecture HydroWatch

## 1. Vue d'ensemble

```mermaid
flowchart LR
  subgraph Sources
    SC[SCADA / historique<br/>Parquet+CSV]
    SE[Capteurs temps réel<br/>producteur Kafka]
    DB[(MySQL<br/>référentiel + fuites déclarées)]
  end
  SE -->|hydro.sensors.raw| K[(Kafka)]
  DB -->|binlog| DZ[Debezium] -->|hydro.hydro.leak_events| K

  subgraph Speed layer
    K --> SS[Spark Structured Streaming]
    SS --> BS[Bronze stream]
    SS --> RT[(MySQL rt_zone_metrics)]
    SS --> GRT[Gold rt_zone_metrics]
  end
  RT --> GF[Grafana<br/>alertes temps réel]

  subgraph Batch layer - Airflow
    SC --> BB[Bronze batch]
    K --> BC[Bronze CDC]
    BB & BS & BC --> SV[Silver staging]
    SV --> GE{Great Expectations}
    GE -- OK --> PR[Promotion Silver] --> GO[Gold<br/>cube NRW + features]
    GE -- KO --> Q[blocage + Silver précédent]
    GO --> ML[Entraînement ML<br/>fuites / demande]
  end
  ML --> MLF[MLflow]
  GO & ML --> ST[Streamlit]
  RT --> ST
```

## 2. Pourquoi Lambda (et pas Kappa)

| Critère | Lambda (retenu) | Kappa |
|---|---|---|
| Historique | Reprocessing batch direct depuis le lac (4,5 M lignes, minutes) | Rejouer tout depuis Kafka : rétention longue, coûteux |
| Latence alertes | Speed layer : fenêtre de 5 min | Idem |
| Qualité / reconciliation | Batch = vérité (priorité `batch_scada`), stream comble le « dernier jour » | Un seul code, mais la logique ML lourde (fenêtres 24 h/168 h) est pénible en streaming |
| Coût d'exploitation | Deux chemins à maintenir → **mitigé** par le code commun (`hydrowatch/quality.py`) | Un seul chemin |

Le risque classique de Lambda (logiques divergentes) est réduit : la règle de rejet (`reject_reason`) et les seuils sont partagés
entre le job Silver batch et le streaming.

## 3. Couches de données (Delta Lake)

| Couche | Tables | Contenu |
|---|---|---|
| **Bronze** | `sensor_readings_batch`, `sensor_readings_stream`, `cdc_leak_events`, `ref_*` | Données brutes + métadonnées d'ingestion, append-only, rien n'est perdu |
| **Silver** | `sensor_readings`, `leak_events`, `dim_zones`, `dim_sensors`, `quarantine_sensor_readings` | Typé, dédoublonné, valeurs hors plage en quarantaine (avec motif), PII pseudonymisées |
| **Gold** | `zone_hourly`, `cube_nrw`, `leak_labels`, `features_leak`, `features_demand`, `leak_scores`, `demand_forecast`, `rt_zone_metrics` | Agrégats métier, cube OLAP (`GROUP BY CUBE(district, zone, jour)`), features ML, scores |

Écriture Silver en deux temps : `silver_staging` → validation GE → `_VALIDATED` → promotion atomique (la version précédente est
conservée dans `silver_prev`). Une validation échouée **ne casse jamais** les consommateurs de Silver.

## 4. Speed layer

* `bronze_stream` : `foreachBatch` → append Delta **idempotent** (`txnAppId`/`txnVersion`), statistiques de latence vers MySQL.
* `rt_metrics` : fenêtre de 5 min par zone, watermark 2 min, médianes de débit ;
  `excès = débit_entrant − facturé/0,97 − débit_base × fraction_pertes`.
  Alerte **WARN** si l'excès ≥ 7 % du débit de base, **CRIT** si ≥ 15 % ; pression min < 1,5 / 1,0 bar ; ≥ 15 mesures par fenêtre.
* Sortie : upsert MySQL (Grafana) + Delta Gold.

## 5. Machine learning

| Tâche | Modèles candidats | Découpage | Sélection |
|---|---|---|---|
| Détection de fuite (classification zone-heure) | LR, Random Forest, GBT | temporel 60/15/25, étiquettes mûres (72 h), poids de classes | meilleur AUC-PR en validation, ré-entraîné train+val, un seul test |
| Prévision demande H+1 | Régression linéaire, RF, GBT | temporel 60/20/20 | meilleur RMSE en validation ; référence = persistance |

Résultats (test) : fuites AUC-PR 0,967 / rappel 0,94 / précision 1,0 ; demande MAE 0,96 m³/h (−89 % vs persistance).
Ces valeurs reflètent des **données simulées** (signal propre) ; voir README. Toutes les exécutions sont tracées dans MLflow
(paramètres, métriques, modèle).

## 6. Limites connues

* Spark en mode local, Airflow SequentialExecutor, Kafka à 1 broker : topologie de laboratoire, non résiliente.
* Les étiquettes de fuite supposent qu'une fuite est déclarée avec délai ; les fuites jamais déclarées restent des faux négatifs « invisibles ».
* Pas de MinIO/S3, pas de TLS ni d'authentification Kafka (voir `governance/securite.md`).
* Pas de feedback loop automatisé (réentraînement déclenché par dérive) : le DAG réentraîne quotidiennement.
