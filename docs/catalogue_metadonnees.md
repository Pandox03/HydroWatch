# Catalogue de metadonnees - HydroWatch

_Genere automatiquement le 2026-12-20 23:37 UTC par `scripts/build_catalogue.py` (dictionnaire `governance/data_dictionary.yml` + schemas reels des tables Delta)._

**Proprietaire :** Equipe HydroWatch (Imad Guidouh, Zakaria Bejgana, Zini Ayoub)

## Vue d'ensemble

| Table | Couche | Lignes | Taille (Mo) | PII | Retention | MAJ |
|---|---|---:|---:|---|---|---|
| `bronze/cdc_leak_events` | bronze | 27 | 0.01 | True | 90 jours (minimisation) | 2026-12-20T23:27 |
| `bronze/ref_leak_events_batch` | bronze | 26 | 0.01 | True | 90 jours (minimisation) | 2026-12-20T23:17 |
| `bronze/ref_sensors` | bronze | 106 | 0.0 | False | Duree de vie du reseau | 2026-12-20T23:17 |
| `bronze/ref_zones` | bronze | 20 | 0.01 | False | Duree de vie du reseau | 2026-12-20T23:17 |
| `bronze/sensor_readings_batch` | bronze | 4,548,886 | 44.96 | False | 2 ans | 2026-12-20T23:17 |
| `bronze/sensor_readings_stream` | bronze | 43,582 | 4.56 | False | 2 ans | 2026-12-20T23:37 |
| `silver/dim_sensors` | silver | 106 | 0.0 | False | Duree de vie du reseau | 2026-12-20T23:20 |
| `silver/dim_zones` | silver | 20 | 0.0 | False | Duree de vie du reseau | 2026-12-20T23:20 |
| `silver/leak_events` | silver | 27 | 0.01 | pseudonymised | 5 ans (historique d'incidents d'exploitation) | 2026-12-20T23:27 |
| `silver/quarantine_sensor_readings` | silver | 3,536 | 0.13 | False | 90 jours | 2026-12-20T23:21 |
| `silver/sensor_readings` | silver | 4,555,076 | 56.8 | False | 2 ans | 2026-12-20T23:22 |
| `gold/cube_nrw` | gold | 1,472 | 0.04 | False | 2 ans | 2026-12-20T23:25 |
| `gold/demand_forecast` | gold | 10,710 | 0.19 | False | 1 an | 2026-12-20T23:36 |
| `gold/features_demand` | gold | 14,328 | 0.91 | False | 2 ans | 2026-12-20T23:26 |
| `gold/features_leak` | gold | 14,328 | 2.04 | False | 2 ans | 2026-12-20T23:26 |
| `gold/leak_labels` | gold | 14,328 | 0.06 | False | 2 ans | 2026-12-20T23:25 |
| `gold/leak_scores` | gold | 14,328 | 0.13 | False | 1 an | 2026-12-20T23:31 |
| `gold/rt_zone_metrics` | gold | 2,580 | 3.35 | False | 30 jours | 2026-12-20T23:23 |
| `gold/zone_hourly` | gold | 14,480 | 0.98 | False | 2 ans | 2026-12-20T23:25 |

## Detail par table

### `bronze/cdc_leak_events`

- **Description :** Enveloppes Debezium brutes (before/after/op) des changements de la table MySQL leak_events.
- **Source :** Kafka topic hydro.hydro.leak_events (CDC MySQL via Debezium)
- **Rafraichissement :** A chaque execution du DAG (union + dedup par offset)
- **Retention :** 90 jours (minimisation)
- **Donnees personnelles :** True - Contient technician_name et intervention_address en clair - acces restreint a Bronze.
- **Etat :** 27 lignes, version Delta 2, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `_kafka_topic` | PrimitiveType("string") |  |
| `_kafka_partition` | PrimitiveType("integer") |  |
| `_kafka_offset` | PrimitiveType("long") |  |
| `_kafka_ts` | PrimitiveType("timestamp") |  |
| `_kafka_key` | PrimitiveType("string") |  |
| `_raw_payload` | PrimitiveType("string") |  |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |

### `bronze/ref_leak_events_batch`

- **Description :** Chargement initial des fuites declarees (export CSV de la table MySQL).
- **Source :** CSV reference/leak_events.csv
- **Rafraichissement :** Recalcul complet
- **Retention :** 90 jours (minimisation)
- **Donnees personnelles :** True - Contient technician_name et intervention_address en clair.
- **Etat :** 26 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `leak_id` | PrimitiveType("string") | Identifiant de la fuite. |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `pipe_id` | PrimitiveType("string") |  |
| `started_at` | PrimitiveType("string") |  |
| `detected_at` | PrimitiveType("string") |  |
| `repaired_at` | PrimitiveType("string") |  |
| `flow_loss_m3h` | PrimitiveType("string") |  |
| `abrupt` | PrimitiveType("string") |  |
| `severity` | PrimitiveType("string") |  |
| `technician_name` | PrimitiveType("string") |  |
| `intervention_address` | PrimitiveType("string") |  |
| `status` | PrimitiveType("string") | OPEN ou REPAIRED. |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |
| `_input_file` | PrimitiveType("string") |  |

### `bronze/ref_sensors`

- **Description :** Referentiel des capteurs tel que recu.
- **Source :** CSV reference/sensors.csv
- **Rafraichissement :** Recalcul complet
- **Retention :** Duree de vie du reseau
- **Donnees personnelles :** False
- **Etat :** 106 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `sensor_type` | PrimitiveType("string") | FLOW_IN (debit d'entree), BILLED_FLOW (agregat compteurs abonnes), PRESSURE, LEVEL (reservoir), TEMPERATURE. |
| `unit` | PrimitiveType("string") | Unite (m3/h, bar, pct, degC). |
| `location` | PrimitiveType("string") |  |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |
| `_input_file` | PrimitiveType("string") |  |

### `bronze/ref_zones`

- **Description :** Referentiel des zones de distribution (DMA) tel que recu.
- **Source :** CSV reference/zones.csv (export MySQL zones)
- **Rafraichissement :** Recalcul complet
- **Retention :** Duree de vie du reseau
- **Donnees personnelles :** False
- **Etat :** 20 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `zone_name` | PrimitiveType("string") |  |
| `district` | PrimitiveType("string") |  |
| `latitude` | PrimitiveType("string") |  |
| `longitude` | PrimitiveType("string") |  |
| `n_connections` | PrimitiveType("string") |  |
| `pipe_length_km` | PrimitiveType("string") |  |
| `avg_pipe_age_years` | PrimitiveType("string") |  |
| `has_reservoir` | PrimitiveType("string") |  |
| `nominal_pressure_bar` | PrimitiveType("string") |  |
| `base_flow_m3h` | PrimitiveType("string") |  |
| `baseline_loss_frac` | PrimitiveType("string") |  |
| `peak_shift_h` | PrimitiveType("string") |  |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |
| `_input_file` | PrimitiveType("string") |  |

### `bronze/sensor_readings_batch`

- **Description :** Historique SCADA brut (1 mesure/capteur/minute), tel que recu des exports Parquet.
- **Source :** Fichiers Parquet journaliers (chemin batch)
- **Rafraichissement :** Recalcul complet a chaque execution du DAG (idempotent)
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 4,548,886 lignes, version Delta 1, partitions ['date']

| Colonne | Type | Description |
|---|---|---|
| `event_id` | PrimitiveType("string") | Identifiant du message = sensor_id|epoch_seconds. |
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `event_ts` | PrimitiveType("string") | Horodatage de la mesure (UTC). |
| `value` | PrimitiveType("double") | Valeur mesuree, dans l'unite du capteur. |
| `unit` | PrimitiveType("string") | Unite (m3/h, bar, pct, degC). |
| `date` | PrimitiveType("date") |  |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |
| `_input_file` | PrimitiveType("string") |  |

### `bronze/sensor_readings_stream`

- **Description :** Messages Kafka bruts de la telemetrie temps reel, avec metadonnees Kafka (partition/offset) et charge utile d'origine.
- **Source :** Kafka topic hydro.sensors.raw (Spark Structured Streaming)
- **Rafraichissement :** Continu (micro-batch 10 s, ecriture idempotente)
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 43,582 lignes, version Delta 185, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `event_id` | PrimitiveType("string") | Identifiant du message = sensor_id|epoch_seconds. |
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `event_ts` | PrimitiveType("string") | Horodatage de la mesure (UTC). |
| `value` | PrimitiveType("double") | Valeur mesuree, dans l'unite du capteur. |
| `unit` | PrimitiveType("string") | Unite (m3/h, bar, pct, degC). |
| `producer` | PrimitiveType("string") |  |
| `_raw_payload` | PrimitiveType("string") |  |
| `_kafka_key` | PrimitiveType("string") |  |
| `_kafka_partition` | PrimitiveType("integer") |  |
| `_kafka_offset` | PrimitiveType("long") |  |
| `_kafka_ts` | PrimitiveType("timestamp") |  |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |

### `silver/dim_sensors`

- **Description :** Dimension capteurs (type, unite, zone).
- **Source :** Bronze ref_sensors
- **Rafraichissement :** DAG quotidien
- **Retention :** Duree de vie du reseau
- **Donnees personnelles :** False
- **Etat :** 106 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `sensor_type` | PrimitiveType("string") | FLOW_IN (debit d'entree), BILLED_FLOW (agregat compteurs abonnes), PRESSURE, LEVEL (reservoir), TEMPERATURE. |
| `unit` | PrimitiveType("string") | Unite (m3/h, bar, pct, degC). |
| `location` | PrimitiveType("string") |  |

### `silver/dim_zones`

- **Description :** Dimension zones de distribution (taille, age du reseau, pression nominale, debit moyen).
- **Source :** Bronze ref_zones
- **Rafraichissement :** DAG quotidien
- **Retention :** Duree de vie du reseau
- **Donnees personnelles :** False
- **Etat :** 20 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `zone_name` | PrimitiveType("string") |  |
| `district` | PrimitiveType("string") |  |
| `latitude` | PrimitiveType("double") |  |
| `longitude` | PrimitiveType("double") |  |
| `n_connections` | PrimitiveType("integer") |  |
| `pipe_length_km` | PrimitiveType("double") |  |
| `avg_pipe_age_years` | PrimitiveType("double") |  |
| `has_reservoir` | PrimitiveType("boolean") |  |
| `nominal_pressure_bar` | PrimitiveType("double") |  |
| `base_flow_m3h` | PrimitiveType("double") |  |
| `baseline_loss_frac` | PrimitiveType("double") |  |

### `silver/leak_events`

- **Description :** Etat courant de chaque fuite declaree (CDC prioritaire sur le chargement initial). Technicien pseudonymise, adresse supprimee.
- **Source :** Bronze cdc_leak_events + ref_leak_events_batch
- **Rafraichissement :** DAG quotidien
- **Retention :** 5 ans (historique d'incidents d'exploitation)
- **Donnees personnelles :** pseudonymised - technician_id = SHA-256(sel + nom) tronque ; aucun nom ni adresse.
- **Qualite :** Great Expectations (unicite, statuts, coherence temporelle, absence d'identifiants directs)
- **Etat :** 27 lignes, version Delta 2, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `leak_id` | PrimitiveType("string") | Identifiant de la fuite. |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `pipe_id` | PrimitiveType("string") |  |
| `started_at` | PrimitiveType("timestamp") |  |
| `detected_at` | PrimitiveType("timestamp") |  |
| `repaired_at` | PrimitiveType("timestamp") |  |
| `flow_loss_m3h` | PrimitiveType("double") |  |
| `severity` | PrimitiveType("string") |  |
| `status` | PrimitiveType("string") | OPEN ou REPAIRED. |
| `technician_id` | PrimitiveType("string") | Pseudonyme du technicien (SHA-256 sale, tronque). |
| `_origin` | PrimitiveType("string") |  |

### `silver/quarantine_sensor_readings`

- **Description :** Mesures rejetees (valeur nulle, code erreur -999, hors bornes physiques, capteur inconnu) avec motif.
- **Source :** Bronze batch + stream
- **Rafraichissement :** DAG quotidien
- **Retention :** 90 jours
- **Donnees personnelles :** False
- **Etat :** 3,536 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `event_id` | PrimitiveType("string") | Identifiant du message = sensor_id|epoch_seconds. |
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `event_ts` | PrimitiveType("string") | Horodatage de la mesure (UTC). |
| `value` | PrimitiveType("double") | Valeur mesuree, dans l'unite du capteur. |
| `sensor_type` | PrimitiveType("string") | FLOW_IN (debit d'entree), BILLED_FLOW (agregat compteurs abonnes), PRESSURE, LEVEL (reservoir), TEMPERATURE. |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |
| `reject_reason` | PrimitiveType("string") | Motif de rejet en quarantaine (NULL_VALUE, SENSOR_ERROR_CODE, FLOW_OUT_OF_RANGE, PRESSURE_OUT_OF_RANGE, ...). |

### `silver/sensor_readings`

- **Description :** Mesures nettoyees, typees, dedupliquees ; batch et stream reconcilies (batch prioritaire).
- **Source :** Bronze batch + stream
- **Rafraichissement :** DAG quotidien, apres validation Great Expectations
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Qualite :** Great Expectations (non-null, domaines, bornes physiques, unicite (sensor_id,event_ts), couverture)
- **Etat :** 4,555,076 lignes, version Delta 1, partitions ['event_date']

| Colonne | Type | Description |
|---|---|---|
| `event_id` | PrimitiveType("string") | Identifiant du message = sensor_id|epoch_seconds. |
| `sensor_id` | PrimitiveType("string") | Identifiant du capteur, ex. Z05-FIN. |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `sensor_type` | PrimitiveType("string") | FLOW_IN (debit d'entree), BILLED_FLOW (agregat compteurs abonnes), PRESSURE, LEVEL (reservoir), TEMPERATURE. |
| `event_ts` | PrimitiveType("timestamp") | Horodatage de la mesure (UTC). |
| `event_date` | PrimitiveType("date") | Date de la mesure (partition). |
| `value` | PrimitiveType("double") | Valeur mesuree, dans l'unite du capteur. |
| `unit` | PrimitiveType("string") | Unite (m3/h, bar, pct, degC). |
| `_source` | PrimitiveType("string") | Origine de la ligne (batch_scada, stream_kafka, cdc_debezium_mysql). |
| `_ingestion_ts` | PrimitiveType("timestamp") | Horodatage d'ingestion dans la plateforme. |

### `gold/cube_nrw`

- **Description :** Cube analytique Spark SQL (CUBE district x zone x jour) - volumes, eau non facturee (NRW), pression, heures de fuite.
- **Source :** gold/zone_hourly, gold/leak_labels
- **Rafraichissement :** DAG quotidien
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 1,472 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `district` | PrimitiveType("string") |  |
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `day` | PrimitiveType("date") |  |
| `grouping_level` | PrimitiveType("long") |  |
| `n_hours` | PrimitiveType("long") |  |
| `volume_in_m3` | PrimitiveType("double") |  |
| `volume_billed_m3` | PrimitiveType("double") |  |
| `volume_lost_m3` | PrimitiveType("double") |  |
| `nrw_pct` | PrimitiveType("double") | Eau non facturee (Non-Revenue Water) en %. |
| `pressure_avg_bar` | PrimitiveType("double") | Pression moyenne (bar). |
| `pressure_min_bar` | PrimitiveType("double") | Pression minimale (bar). |
| `leak_hours` | PrimitiveType("long") |  |

### `gold/demand_forecast`

- **Description :** Previsions de demande H+1 par zone vs valeurs reelles (MLlib).
- **Source :** gold/features_demand + modele MLlib
- **Rafraichissement :** DAG quotidien (apres entrainement)
- **Retention :** 1 an
- **Donnees personnelles :** False
- **Etat :** 10,710 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `forecast_for_ts` | PrimitiveType("timestamp") |  |
| `y_true_m3h` | PrimitiveType("double") |  |
| `y_pred_m3h` | PrimitiveType("double") | Demande facturee prevue pour l'heure suivante (m3/h). |
| `split` | PrimitiveType("string") |  |
| `model` | PrimitiveType("string") |  |

### `gold/features_demand`

- **Description :** Features de prevision de demande H+1 (retards 1/2/3/24/168 h, moyenne 24 h, saisonnalite, temperature).
- **Source :** gold/zone_hourly, silver/dim_zones
- **Rafraichissement :** DAG quotidien
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 14,328 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `demand_ratio` | PrimitiveType("double") |  |
| `target_ratio_next_h` | PrimitiveType("double") |  |
| `demand_ratio_lag1h` | PrimitiveType("double") |  |
| `demand_ratio_lag2h` | PrimitiveType("double") |  |
| `demand_ratio_lag3h` | PrimitiveType("double") |  |
| `demand_ratio_lag24h` | PrimitiveType("double") |  |
| `demand_ratio_lag168h` | PrimitiveType("double") |  |
| `demand_roll_mean_24h` | PrimitiveType("double") |  |
| `temp_c` | PrimitiveType("double") |  |
| `hod` | PrimitiveType("integer") |  |
| `hod_next` | PrimitiveType("integer") |  |
| `dow` | PrimitiveType("integer") |  |
| `is_weekend` | PrimitiveType("integer") |  |
| `month` | PrimitiveType("integer") |  |
| `n_connections` | PrimitiveType("integer") |  |
| `base_flow_m3h` | PrimitiveType("double") |  |

### `gold/features_leak`

- **Description :** Features de detection de fuites (ecarts au profil normal, derives, moyennes glissantes) + etiquette.
- **Source :** gold/zone_hourly, gold/leak_labels, silver/dim_zones
- **Rafraichissement :** DAG quotidien
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 14,328 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `label_leak` | PrimitiveType("integer") | 1 si une fuite declaree est active sur la zone pendant l'heure (verite terrain). |
| `leak_flow_loss_m3h` | PrimitiveType("double") |  |
| `label_mature` | PrimitiveType("boolean") |  |
| `flow_in_med_m3h` | PrimitiveType("double") | Mediane horaire du debit d'entree (robuste aux pics). |
| `flow_in_min_m3h` | PrimitiveType("double") |  |
| `billed_m3h` | PrimitiveType("double") | Debit facture moyen (agregat compteurs intelligents). |
| `nrw_ratio` | PrimitiveType("double") | (debit entree - debit facture) / debit entree. |
| `flow_ratio_base` | PrimitiveType("double") |  |
| `pressure_avg_bar` | PrimitiveType("double") | Pression moyenne (bar). |
| `pressure_min_bar` | PrimitiveType("double") | Pression minimale (bar). |
| `pressure_std_bar` | PrimitiveType("double") |  |
| `flow_vs_baseline` | PrimitiveType("double") |  |
| `pressure_vs_baseline` | PrimitiveType("double") |  |
| `nrw_vs_baseline` | PrimitiveType("double") |  |
| `d_pressure_1h` | PrimitiveType("double") |  |
| `d_flow_1h` | PrimitiveType("double") |  |
| `pressure_vs_baseline_roll6h` | PrimitiveType("double") |  |
| `pressure_vs_baseline_roll12h` | PrimitiveType("double") |  |
| `pressure_vs_baseline_roll24h` | PrimitiveType("double") |  |
| `nrw_vs_baseline_roll6h` | PrimitiveType("double") |  |
| `nrw_vs_baseline_roll12h` | PrimitiveType("double") |  |
| `nrw_vs_baseline_roll24h` | PrimitiveType("double") |  |
| `temp_c` | PrimitiveType("double") |  |
| `hod` | PrimitiveType("integer") |  |
| `dow` | PrimitiveType("integer") |  |
| `is_weekend` | PrimitiveType("integer") |  |
| `is_night` | PrimitiveType("integer") |  |
| `n_connections` | PrimitiveType("integer") |  |
| `pipe_length_km` | PrimitiveType("double") |  |
| `avg_pipe_age_years` | PrimitiveType("double") |  |
| `nominal_pressure_bar` | PrimitiveType("double") |  |
| `base_flow_m3h` | PrimitiveType("double") |  |

### `gold/leak_labels`

- **Description :** Verite terrain - une fuite declaree chevauche-t-elle l'heure ? (etiquette ML)
- **Source :** Silver zone_hourly x leak_events
- **Rafraichissement :** DAG quotidien
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 14,328 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `label_leak` | PrimitiveType("integer") | 1 si une fuite declaree est active sur la zone pendant l'heure (verite terrain). |
| `leak_flow_loss_m3h` | PrimitiveType("double") |  |

### `gold/leak_scores`

- **Description :** Probabilite de fuite par zone et par heure (MLlib) avec indicateur d'ensemble train/val/test.
- **Source :** gold/features_leak + modele MLlib
- **Rafraichissement :** DAG quotidien (apres entrainement)
- **Retention :** 1 an
- **Donnees personnelles :** False
- **Etat :** 14,328 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `label_leak` | PrimitiveType("integer") | 1 si une fuite declaree est active sur la zone pendant l'heure (verite terrain). |
| `label_mature` | PrimitiveType("boolean") |  |
| `prob_leak` | PrimitiveType("double") | Probabilite de fuite predite par le modele. |
| `pred_leak` | PrimitiveType("integer") |  |
| `split` | PrimitiveType("string") |  |
| `model` | PrimitiveType("string") |  |

### `gold/rt_zone_metrics`

- **Description :** Vue temps reel (fenetres 5 min par zone) avec alertes ; la derniere ligne par (zone, fenetre) fait foi.
- **Source :** Kafka via Spark Structured Streaming (speed layer)
- **Rafraichissement :** Continu (10 s)
- **Retention :** 30 jours
- **Donnees personnelles :** False
- **Etat :** 2,580 lignes, version Delta 102, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `window_start` | PrimitiveType("timestamp") |  |
| `window_end` | PrimitiveType("timestamp") |  |
| `processed_at` | PrimitiveType("timestamp") |  |
| `flow_in_m3h` | PrimitiveType("double") |  |
| `billed_m3h` | PrimitiveType("double") | Debit facture moyen (agregat compteurs intelligents). |
| `excess_flow_m3h` | PrimitiveType("double") |  |
| `excess_ratio` | PrimitiveType("double") |  |
| `nrw_pct` | PrimitiveType("double") | Eau non facturee (Non-Revenue Water) en %. |
| `pressure_avg_bar` | PrimitiveType("double") | Pression moyenne (bar). |
| `pressure_min_bar` | PrimitiveType("double") | Pression minimale (bar). |
| `n_readings` | PrimitiveType("long") |  |
| `alert_level` | PrimitiveType("string") | OK, WARNING ou CRITICAL. |
| `alert_type` | PrimitiveType("string") | NONE, LEAK_SUSPECTED ou LOW_PRESSURE. |

### `gold/zone_hourly`

- **Description :** Vue fusionnee batch + speed, 1 ligne par zone et par heure (debits, pressions, temperature, part de chaque source).
- **Source :** Silver sensor_readings
- **Rafraichissement :** DAG quotidien
- **Retention :** 2 ans
- **Donnees personnelles :** False
- **Etat :** 14,480 lignes, version Delta 1, partitions aucune

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | PrimitiveType("string") | Identifiant de la zone de distribution (DMA), ex. Z05. |
| `hour_ts` | PrimitiveType("timestamp") | Heure (UTC) de l'agregat. |
| `flow_in_avg_m3h` | PrimitiveType("double") |  |
| `flow_in_med_m3h` | PrimitiveType("double") | Mediane horaire du debit d'entree (robuste aux pics). |
| `flow_in_min_m3h` | PrimitiveType("double") |  |
| `billed_m3h` | PrimitiveType("double") | Debit facture moyen (agregat compteurs intelligents). |
| `pressure_avg_bar` | PrimitiveType("double") | Pression moyenne (bar). |
| `pressure_min_bar` | PrimitiveType("double") | Pression minimale (bar). |
| `pressure_max_bar` | PrimitiveType("double") |  |
| `pressure_std_bar` | PrimitiveType("double") |  |
| `level_avg_pct` | PrimitiveType("double") |  |
| `n_flow_in` | PrimitiveType("long") |  |
| `n_billed` | PrimitiveType("long") |  |
| `n_readings` | PrimitiveType("long") |  |
| `n_from_batch` | PrimitiveType("long") |  |
| `n_from_stream` | PrimitiveType("long") |  |
| `temp_c` | PrimitiveType("double") |  |
| `zone_name` | PrimitiveType("string") |  |
| `district` | PrimitiveType("string") |  |
| `hour_complete` | PrimitiveType("boolean") |  |
| `day` | PrimitiveType("date") |  |
