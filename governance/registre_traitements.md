# Registre des traitements de données personnelles (RGPD art. 30)

| Champ | Valeur |
|---|---|
| Responsable du traitement | Exploitant du réseau (rôle simulé dans ce projet académique) |
| Équipe technique | Imad Guidouh, Zakaria Bejgana, Ayoub Zini |
| Nature des données | **Aucune donnée d'abonné.** Seules données personnelles : nom du technicien d'intervention et adresse d'intervention (table `leak_events`) |
| Origine | Saisie opérateur dans MySQL (simulée par `ingestion/live_producer.py` ; noms fictifs) |
| Finalité | Suivi des interventions sur fuites ; construction d'étiquettes pour la détection de fuites |
| Base légale (cible) | Intérêt légitime de l'exploitant (gestion du service public d'eau) |
| Destinataires | Opérateurs réseau (MySQL) ; équipe data (Silver/Gold, **sans identité**) ; Grafana : vues sans PII |
| Durée de conservation | MySQL/Bronze : 12 mois ; Silver/Gold : pseudonymes, durée du service ; Kafka : 7 jours |
| Transferts hors UE | Aucun |

## Mesures techniques

| Principe | Mise en œuvre |
|---|---|
| Minimisation | L'adresse d'intervention n'entre **jamais** dans Silver ; le nom est remplacé par `technician_id` |
| Pseudonymisation | `substr(sha2(PSEUDO_SALT || nom, 256), 1, 16)`, sel hors dépôt (`.env`) |
| Contrôle automatique | Great Expectations vérifie qu'aucun identifiant direct n'atteint Silver (échec = promotion bloquée) |
| Moindre privilège | `hydro_app` (pas de DROP), `debezium` (réplication seule), `grafana_ro` (SELECT sur tables sans PII) |
| Droit à l'effacement | `scripts/rgpd_forget_technician.py` : MySQL + Bronze (batch, CDC brut) + Silver ; journal sans nom (`data/reports/rgpd_erasure_log.jsonl`) |
| Télémétrie | Désactivée (`GX_ANALYTICS_ENABLED=False`) |

## Limites reconnues

* Le nom reste dans l'événement Kafka jusqu'à l'expiration de la rétention (7 jours) ; en production, chiffrement par champ ou
  tokenisation en amont de Debezium.
* La pseudonymisation par hachage salé est réversible par dictionnaire pour un petit annuaire de techniciens : le sel doit rester secret.
* Aucune analyse d'impact (AIPD) n'est nécessaire à ce niveau de sensibilité, mais elle serait à réévaluer avec de vraies données d'abonnés (consommation individuelle).
