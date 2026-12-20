#!/bin/sh
# Schema + comptes a moindre privilege. Les mots de passe viennent de l'environnement (.env).
set -e

mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<EOSQL
CREATE DATABASE IF NOT EXISTS hydro CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE hydro;

-- Referentiel reseau --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS zones (
  zone_id               VARCHAR(8)   PRIMARY KEY,
  zone_name             VARCHAR(80)  NOT NULL,
  district              VARCHAR(40)  NOT NULL,
  latitude              DOUBLE,
  longitude             DOUBLE,
  n_connections         INT          NOT NULL,
  pipe_length_km        DOUBLE,
  avg_pipe_age_years    DOUBLE,
  has_reservoir         TINYINT(1)   NOT NULL DEFAULT 0,
  nominal_pressure_bar  DOUBLE       NOT NULL,
  base_flow_m3h         DOUBLE       NOT NULL,
  baseline_loss_frac    DOUBLE       NOT NULL,
  peak_shift_h          DOUBLE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sensors (
  sensor_id    VARCHAR(16) PRIMARY KEY,
  zone_id      VARCHAR(8)  NOT NULL,
  sensor_type  VARCHAR(16) NOT NULL,
  unit         VARCHAR(8)  NOT NULL,
  location     VARCHAR(80)
) ENGINE=InnoDB;

-- Interventions / fuites declarees : source CDC (Debezium). Contient des donnees personnelles
-- (technician_name, intervention_address) -> pseudonymisees des Silver (cf. governance/).
CREATE TABLE IF NOT EXISTS leak_events (
  leak_id               VARCHAR(16)  PRIMARY KEY,
  zone_id               VARCHAR(8)   NOT NULL,
  pipe_id               VARCHAR(24),
  started_at            DATETIME(3)  NOT NULL,
  detected_at           DATETIME(3)  NOT NULL,
  repaired_at           DATETIME(3)  NULL,
  flow_loss_m3h         DECIMAL(8,2) NOT NULL,
  severity              VARCHAR(8)   NOT NULL,
  status                VARCHAR(10)  NOT NULL,
  technician_name       VARCHAR(80),
  intervention_address  VARCHAR(160),
  KEY idx_zone (zone_id)
) ENGINE=InnoDB;

-- Sorties de la speed layer (lues par Grafana) -------------------------------------
CREATE TABLE IF NOT EXISTS rt_zone_metrics (
  zone_id           VARCHAR(8)  NOT NULL,
  window_start      DATETIME(3) NOT NULL,
  window_end        DATETIME(3) NOT NULL,
  processed_at      DATETIME(3) NOT NULL,
  flow_in_m3h       DOUBLE NULL,
  billed_m3h        DOUBLE NULL,
  excess_flow_m3h   DOUBLE NULL,
  excess_ratio      DOUBLE NULL,
  nrw_pct           DOUBLE NULL,
  pressure_avg_bar  DOUBLE NULL,
  pressure_min_bar  DOUBLE NULL,
  n_readings        INT NULL,
  alert_level       VARCHAR(10) NOT NULL,
  alert_type        VARCHAR(20) NOT NULL,
  PRIMARY KEY (zone_id, window_start),
  KEY idx_processed (processed_at),
  KEY idx_alert (alert_level, processed_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS rt_pipeline_stats (
  id              BIGINT AUTO_INCREMENT PRIMARY KEY,
  batch_id        BIGINT NOT NULL,
  batch_ts        DATETIME(3) NOT NULL,
  rows_ingested   INT NOT NULL,
  avg_latency_ms  DOUBLE,
  max_latency_ms  DOUBLE,
  KEY idx_ts (batch_ts)
) ENGINE=InnoDB;

-- Securite : moindre privilege --------------------------------------------------------
CREATE USER IF NOT EXISTS 'hydro_app'@'%'   IDENTIFIED BY '${MYSQL_APP_PASSWORD}';
GRANT SELECT, INSERT, UPDATE, DELETE ON hydro.* TO 'hydro_app'@'%';

CREATE USER IF NOT EXISTS 'debezium'@'%'    IDENTIFIED BY '${DEBEZIUM_PASSWORD}';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';

CREATE USER IF NOT EXISTS 'grafana_ro'@'%'  IDENTIFIED BY '${GRAFANA_RO_PASSWORD}';
-- lecture seule, et uniquement les tables sans donnees personnelles
GRANT SELECT ON hydro.zones           TO 'grafana_ro'@'%';
GRANT SELECT ON hydro.sensors         TO 'grafana_ro'@'%';
GRANT SELECT ON hydro.rt_zone_metrics TO 'grafana_ro'@'%';
GRANT SELECT ON hydro.rt_pipeline_stats TO 'grafana_ro'@'%';
FLUSH PRIVILEGES;
EOSQL
