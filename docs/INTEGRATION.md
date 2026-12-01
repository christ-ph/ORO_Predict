# Contrat amont ORO — à valider avec l'équipe de réception

Ce service ne réanalyse ni photo ni GPS. Il consomme uniquement des événements métier issus du microservice de validation. Les identifiants des citoyens, photos, URLs d'images ne sont jamais nécessaires. Une base MongoDB Atlas éventuelle reste sous la responsabilité du service amont. Le transport recommandé est une API REST en lecture seule ou un push authentifié : aucune connexion directe à la collection de production n'est présumée.

## Correspondance à négocier

| Amont ORO | Contrat de prédiction | Règle |
|---|---|---|
| id du signalement | report_id | stable |
| id événement / révision | event_id / revision | unique, croissant par rapport |
| statut VALIDE | VALIDATED | jamais EN_ATTENTE ni NON_VALIDE |
| annulation d'un rapport validé | REVOKED | nouvelle révision |
| id zone | zone_id | enregistré par POST /zones |
| id incident | incident_id | même incident pour plusieurs confirmations ; ne pas utiliser automatiquement zone_id |
| date_creation | occurred_at | date UTC avec fuseau |
| date de validation | validated_at | date réelle, pas date d'import fictive |
| date modification | updated_at | date de la révision |
| couverture quotidienne | coverage | attestation que la collecte des données est complète, même si 0 incident |

Si aucun identifiant incident stable n'existe, l'équipe doit le définir (ou changer la cible en nombre de signalements). Si la source ne possède pas d'historique des dates de disponibilité, importer à la date réelle d'import et attendre assez d'historique ; ne pas reconstruire artificiellement une preuve point-in-time.

## Push REST

Préfixe `/api/v1`. Jeton avec `ingest:write`, zones `["*"]`. Créer la zone puis envoyer les événements par paquets de 500 maximum et confirmer la couverture de chaque journée *après* les événements.

```json
{"events":[{"schema_version":"1.0","event_id":"evt-001","report_id":"rep-001","revision":1,"incident_id":"inc-001","zone_id":"ekounou-001","occurred_at":"2026-11-25T08:00:00Z","validated_at":"2026-11-25T08:15:00Z","updated_at":"2026-11-25T08:15:00Z","status":"VALIDATED"}]}
```

POST `/zones` : `{"zone_id":"ekounou-001","name":"Ekounou"}`. POST `/coverage` : `{"zone_id":"ekounou-001","day":"2026-11-25"}`. La réponse d'ingestion contient `inserted`, `duplicates`, `quarantined`. Une quarantaine conserve uniquement le motif et l'ID ; la source corrige et renvoie avec un contrat valide.

## Pull REST

Configurer `UPSTREAM_URL` (URL HTTPS complète du flux adapté), `UPSTREAM_TOKEN`. Le worker appelle `GET URL?cursor=...&limit=500`, avec timeout, et attend :

```json
{"zones":[{"id":"ekounou-001","name":"Ekounou"}],"events":[],"coverage":[{"zone_id":"ekounou-001","day":"2026-11-25"}],"next_cursor":"opaque-001","has_more":false}
```

Le curseur est opaque et doit progresser ; une page vide finale peut omettre le nouveau curseur. Les écritures sont idempotentes et le checkpoint vient après traitement ; l'amont doit permettre les corrections via événements et un flux ordonné, ou une reprise par export. Ne pas signaler la couverture d'une journée avant la dernière page contenant ses événements. Un job `sync` est planifié chaque heure ; en cas d'échec, lancer `python -m oro.cli sync` après correction.

## Import d'un historique JSONL

Chaque ligne contient `type`: `zone`, `event` ou `coverage`. Pour les événements, `event` contient le contrat ci-dessus. Pour zone/couverture, champs comme les routes API. `received_at` n'est lu qu'avec `--trusted-history`, réservé à un export attestant les dates historiques de réception (pas simplement les dates de création). Importer d'abord les zones, puis les événements dans l'ordre des révisions, puis la couverture.

```bash
python -m oro.cli import /chemin/export.jsonl --trusted-history
```

Aucune donnée réelle n'est fournie. Les données générées par `demo` sont strictement fictives.
