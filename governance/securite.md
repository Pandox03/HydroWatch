# Sécurité

## État actuel (laboratoire Docker)

| Domaine | Mesure en place |
|---|---|
| Secrets | `.env` non versionné ; `.env.example` ne contient que des valeurs de **dev** |
| MySQL | 3 comptes à privilèges minimaux : `hydro_app` (lecture/écriture sans DROP), `debezium` (REPLICATION + SELECT), `grafana_ro` (SELECT sur tables sans PII) |
| Données | PII pseudonymisées/supprimées dès Silver ; contrôle automatique GE |
| Réseau | Réseau Docker interne `hydro` ; seuls les ports utiles sont publiés sur l'hôte |
| Intégrité | Écritures Delta transactionnelles ; ingestion streaming idempotente ; promotion Silver conditionnée par GE |
| Traçabilité | Tout run ML est journalisé dans MLflow ; effacements RGPD journalisés (sans identité) |

## À durcir avant une mise en production

1. Remplacer tous les mots de passe par des secrets gérés (Docker secrets / Vault) ; changer `PSEUDO_SALT`.
2. Kafka : TLS + SASL/SCRAM, ACL par topic ; chiffrement des champs PII dans les événements CDC.
3. MySQL : TLS, comptes nominatifs, audit.
4. Grafana / Airflow / MLflow : SSO, désactivation des comptes `admin/admin`, reverse proxy HTTPS.
5. Lakehouse : stockage objet chiffré (S3/MinIO + SSE), contrôle d'accès par couche (Bronze restreint, Gold large).
6. Sauvegardes : snapshots Delta (`VACUUM` avec rétention maîtrisée) et sauvegarde MySQL.
