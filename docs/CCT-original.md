---
title: "Cahier de conception technique — ORO"
version: "0.1"
date: "2026-11-28"
---

# 1. Vue d'ensemble de la solution

Le service `oro-prediction` consomme les signalements déjà validés par ORO, construit des séries spatio-temporelles par zone et publie des prévisions de demande observée. Il est indépendant du moteur de validation photo/GPS. La version initiale est un microservice modulaire avec un processus API et des workers séparés, plutôt qu'une multiplication de microservices réseau. Les modules logiques peuvent être extraits ultérieurement.

**Principes :** contrats versionnés ; données point-in-time ; traitements idempotents ; stockage privé ; modèle chargé en mémoire ; artefacts immuables ; promotion contrôlée ; dégradation explicite ; coûts CPU maîtrisés.

Le besoin de collecte réel n'étant pas une étiquette disponible confirmée, la cible initiale est le nombre d'incidents distincts validés sur un horizon futur. Le score de priorité combine prévision et récence. La décision de collecte reste humaine. Les objectifs et identifiants d'exigences renvoient au CDC v0.1.

# 2. Architecture logique

## 2.1 Composants et responsabilités

| Composant | Responsabilité | Interface / dépendance |
|---|---|---|
| API Gateway | TLS, auth, quotas, correlation ID | HTTPS ; Nginx + validation JWT côté API |
| Ingestion | Synchronisation incrémentale, checkpoint, rejeu | API amont ou vue SQL lecture seule ; worker |
| Validation | Schéma, zone, statut, déduplication, quarantaine | Pydantic/Pandera ; transaction SQL |
| Prétraitement | Agrégats par zone/jour, fenêtres historiques, fraîcheur | Bibliothèque Python partagée API/training |
| Inférence | Charger champion, prédire, scorer, enregistrer | FastAPI ; `predict()` ; PostgreSQL |
| Registre de modèles | Artefacts, métriques, versions, alias champion/candidate | MLflow et stockage objet |
| Orchestrateur | Planifier ingestion, batch, training, drift et reprise | Prefect ; workers CPU |
| Monitoring / drift | Qualité, distribution, performance retardée, alertes | Evidently ou calculs maison, Prometheus |
| Stockage prédictions | Résultats, exécutions batch, historique et index | PostgreSQL/PostGIS |
| Journalisation / audit | Logs structurés et événements de gouvernance | Loki + audit append-only exporté |

## 2.2 Flux de données
1. Lecture incrémentale des événements selon curseur `(updated_at, event_id)`, avec fenêtre de recouvrement et upsert par version. Checkpoint seulement après commit.
2. Validation et quarantaine des événements non conformes ; relecture après correction autorisée. Les annulations restent historisées et sont exclues des features ultérieures.
3. Génération des features et snapshots. Le worker batch et l'API partagent le même code de transformation.
4. L'API charge un modèle et son manifeste à démarrage. Une requête utilise une seule version ; sortie persistée avant réponse. La restitution lit la base locale.
5. Les résultats et labels arrivés à maturité alimentent la surveillance ; un candidat peut être entraîné puis validé et promu sous contrôle.

**Figure 1 — Architecture logique et circulation des données**

```mermaid
flowchart TD
 S[ORO - signalements validés] --> I[Ingestion et contrôle]
 I --> Q[Quarantaine]
 I --> D[(PostgreSQL et PostGIS)]
 D --> F[Features spatio-temporelles]
 F --> T[Entraînement orchestré]
 T --> R[Registre MLflow]
 R --> P[Inférence et batch]
 F --> P
 G[API Gateway] --> P
 P --> B[(Prédictions)]
 B --> G
 P --> M[Monitoring et audit]
 D --> M
 M --> T
```

## 2.3 Prédiction à la demande
**Figure 2 — Séquence de prédiction synchrone**

```mermaid
sequenceDiagram
 participant C as Client ORO
 participant G as Gateway
 participant A as API inference
 participant F as Features
 participant M as Modele charge
 participant D as Stockage
 C->>G: POST prediction
 G->>A: Requete authentifiee
 A->>F: Zone et date de reference
 F-->>A: Features et fraicheur
 alt Donnees exploitables
 A->>M: Predict
 M-->>A: Score ou quantiles
 A->>D: Persister et auditer
 A-->>G: 200 prediction
 else Donnees insuffisantes
 A-->>G: 422 ou 503
 end
 G-->>C: Reponse
```

L'API refuse une zone non autorisée avant accès aux features. Les timeouts sont bornés ; une prévision de secours n'est retournée que si compatible avec les données et marquée `fallback`. Sinon la réponse explicite l'indisponibilité.

## 2.4 Réentraînement et promotion
**Figure 3 — Séquence de réentraînement et de promotion**

```mermaid
sequenceDiagram
 participant O as Orchestrateur
 participant D as Donnees versionnees
 participant T as Training
 participant R as Registre
 participant V as Validateur
 participant P as Production
 O->>D: Figer snapshot
 O->>T: Entrainer
 T->>R: Enregistrer candidat
 O->>V: Tests et comparaison
 alt Validation et approbation
 V->>R: Promouvoir candidat
 R->>P: Charger en shadow puis canary
 alt SLO respectes
 P->>R: Confirmer champion
 else Anomalie
 P->>R: Restaurer version precedente
 end
 else Echec
 V->>R: Rejeter candidat
 end
```

L'échec d'un job ou d'un contrôle ne modifie pas le champion. La promotion de production exige des preuves de validation, un approbateur habilité et un plan de rollback.

# 3. Modèle de données et contrats

## 3.1 Entités et contraintes

| Entité | Attributs clés | Règles |
|---|---|---|
| `zone` | zone_id UUID, geom, active, geometry_version | SRID 4326 ; GiST ; version géométrique |
| `report_event` | event_id, source_report_id, revision, incident_id, zone_id, occurred_at, validated_at, received_at, status | PK event_id ; unique report_id/revision ; UTC ; révisions immuables |
| `zone_daily` | zone_id, day, as_of, n_incidents, n_reports, coverage, feature_version | PK composite ; distinguer zéro et manquant |
| `feature_snapshot` | snapshot_id, cutoff, uri, sha256, schema_version | Manifeste immuable et contrôles qualité |
| `prediction` | prediction_id, zone_id, as_of, horizon_h, model_version, expected_count, lower, upper, priority_score, quality, created_at | Unique zone/as_of/horizon/version ; intervalle nullable |
| `batch_run` | job_id, as_of, horizon, model_version, status, totals, timestamps | Idempotency key ; état queued/running/succeeded/partial/failed |
| `model_meta` | version, run_id, git_sha, snapshot_id, feature_version, digest, metrics, status | Référence registre ; journal des promotions |
| `quarantine` | event_id, code, received_at, payload_ref | Accès restreint ; TTL et replay audité |
| `audit_event` | audit_id, actor, action, subject, trace_id, ts, result | Append-only ; export hors hôte |

Les coordonnées brutes ne sont conservées que si nécessaires à la résolution des zones ; le pipeline ML utilise `zone_id`. Les agrégations utilisent la date locale Africa/Douala convertie en UTC pour les bornes. Les jours sans collecte de données sont marqués `missing`, pas imputés à zéro par défaut. Une correction arrivée après le cutoff n'est pas disponible lors d'un backtest à ce cutoff.

## 3.2 Exemple d'événement d'entrée (contrat proposé v1)

```json
{
  "schema_version": "1.0",
  "event_id": "evt-0192",
  "report_id": "rep-1024",
  "revision": 1,
  "incident_id": "inc-59",
  "zone_id": "c2f7c3a1-cc55-4ba8-a551-829c5dd412b1",
  "occurred_at": "2026-11-27T15:10:00Z",
  "validated_at": "2026-11-27T15:25:00Z",
  "updated_at": "2026-11-27T15:25:00Z",
  "status": "VALIDATED",
  "latitude": 3.85,
  "longitude": 11.52
}
```

UUID de zone, dates ISO 8601 avec fuseau ; GPS facultatif si zone fiable. Statuts acceptés : `VALIDATED`, `REVOKED` (correction d'un signalement précédemment validé). L'identifiant d'incident est obligatoire pour le comptage distinct ; en son absence, un contrat de regroupement doit être approuvé ou le service prévoit explicitement des signalements, pas des incidents.

## 3.3 API REST

| Méthode et chemin /api/v1 | Accès | Réponse |
|---|---|---|
| POST `/predictions` | prediction:write | 200 prévision ; idempotency-key recommandée |
| GET `/predictions/{id}` | prediction:read | 200 ou 404 |
| GET `/predictions?zone_id=...&horizon_h=24` | prediction:read | 200 liste avec curseur et limite ≤ 100 |
| GET `/priorities?as_of=...&horizon_h=24` | prediction:read | Classement paginé des zones autorisées |
| POST `/batch-runs` | batch:write | 202 + job_id ; traitement asynchrone |
| GET `/batch-runs/{id}` | batch:read | 200 statut et compteurs |
| POST `/training-runs` | ml:train | 202 ; candidat uniquement |
| GET `/models/active` | ml:read | Version, schéma et date de promotion |
| POST `/models/{version}/promotions` | ml:promote | 202 après approbation vérifiée |
| POST `/models/rollback` | ml:rollback | 202 ; version connue et compatible |
| GET `/health/live`, `/health/ready` | réseau interne | 200 ou 503 selon état |

**Requête POST /predictions :**

```json
{"zone_id":"c2f7c3a1-cc55-4ba8-a551-829c5dd412b1",
 "as_of":"2026-11-28T12:00:00Z", "horizon_h":24}
```

**Réponse illustrative (valeurs fictives) :**

```json
{
  "prediction_id": "pred-7021",
  "zone_id": "c2f7c3a1-cc55-4ba8-a551-829c5dd412b1",
  "as_of": "2026-11-28T12:00:00Z",
  "horizon_h": 24,
  "target": "validated_distinct_incidents",
  "expected_count": 8.2,
  "interval_80": {"lower": 4, "upper": 13},
  "priority_score": 76,
  "priority_level": "CRITICAL",
  "risk_kind": "PROXY_NOT_OVERFLOW_PROBABILITY",
  "quality": "OK",
  "feature_cutoff": "2026-11-28T12:00:00Z",
  "data_freshness_seconds": 180,
  "model_version": "12",
  "feature_version": "1.0",
  "fallback": false,
  "trace_id": "tr-123"
}
```

Codes : 400 format invalide ; 401/403 authentification/droits ; 404 zone inconnue ; 409 conflit d'idempotence ; 422 horizon invalide ou données insuffisantes ; 429 quota ; 503 dépendance indisponible. Erreur structurée `code`, `message`, `trace_id`, sans stack trace. Les clients ne fournissent pas de features brutes. Les requêtes `as_of` historiques sont réservées aux rôles autorisés et utilisent le modèle explicitement sélectionné selon la politique d'audit.

## 3.4 Rétention et archivage

| Donnée | Durée initiale proposée | Modalité |
|---|---|---|
| Événements minimisés | 12 mois | Purge ou agrégation, selon base légale |
| Quarantaine | 30 jours | Accès restreint, payload minimal |
| Prédictions / agrégats | 12 / 24 mois | Partition mensuelle, archivage chiffré |
| Logs opérationnels / audit | 30 jours / 12 mois | Rotation, export audit protégé |
| Artefacts et snapshots | Champion + 2 précédents et preuves 12 mois | Versionnage et politique de suppression ; respect des droits applicables |

# 4. Architecture physique

## 4.1 Infrastructure cible
VPS Linux CPU, Docker Compose en phase initiale, réseau privé des conteneurs, seul le reverse proxy expose 443. Accès SSH restreint ; base source ORO par réseau privé/VPN ou HTTPS authentifié. Le stockage de sauvegarde est sur un hôte distinct. Dev local, staging isolé (idéalement VM distincte), production sur hôte dédié. Pas de données personnelles réelles en dev.

**Figure 4 — Infrastructure physique cible (phase initiale)**

```mermaid
flowchart TD
 U[Clients ORO] -->|HTTPS| G[Proxy TLS]
 G --> A[API conteneur]
 subgraph Prive[Reseau prive production]
 A --> D[(PostgreSQL PostGIS)]
 A --> R[MLflow Registry]
 W[Worker Prefect CPU] --> D
 W --> R
 R --> S[(MinIO artefacts)]
 A --> M[Prometheus Grafana Loki]
 W --> M
 end
 D --> B[Backup hors hote chiffre]
 S --> B
 X[Dev et staging isoles] -.-> G
```

| Ressource | Phase initiale proposée | Extension production |
|---|---|---|
| API / proxy | 2 vCPU, 2 Go RAM (budget conteneur) | 2+ replicas derrière load balancer |
| Workers ML | 2–4 vCPU, 4–6 Go RAM | Workers séparés et planification CPU |
| DB + registre + observabilité | 2–4 vCPU, 6–8 Go RAM | DB répliquée, stockage objet durable, monitoring distinct |
| Hôte initial | 8 vCPU, 16 Go RAM, SSD 150 Go | 2+ nœuds applicatifs, DB HA, stockage répliqué |

Dimensionnement indicatif pour 10 000 événements/jour et 1 000 zones ; ajuster après benchmark et mesure de taille des lignes, index, artefacts et logs. Limites CPU/RAM par conteneur ; training hors pics, quota disque et alertes. Le VPS unique est un point de défaillance : le SLO n'est pas garanti. La HA cible requiert plusieurs nœuds, anti-affinité, réplication et tests de basculement. Sauvegarder SQL et artefacts quotidiennement, chiffrés hors hôte ; tester restauration complète.

# 5. Architecture de déploiement

## 5.1 Environnements et conteneurs

| Environnement | Objectif | Données et accès |
|---|---|---|
| Dev | Développement et tests unitaires | Fixtures et données synthétiques |
| Staging | Tests d'intégration, contrats, migration, charge | Échantillons anonymisés ; secrets isolés |
| Prod | Inférence et jobs réels | Accès RBAC, approbations, sauvegardes |

Services Compose : `gateway`, `prediction-api`, `worker`, `prefect-server`, `postgres`, `mlflow`, `minio`, `prometheus`, `grafana`, `loki`, `otel-collector`. Images non-root, healthchecks, réseau privé, volumes persistants, versions épinglées. Aucun port base/registre accessible publiquement. Kubernetes est une évolution (Deployments, Jobs/CronJobs, probes, HPA, NetworkPolicy), pas un prérequis du MVP.

## 5.2 Pipeline CI/CD
**Figure 5 — Pipeline CI/CD applicatif**

```mermaid
flowchart TD
 C[Commit et pull request] --> L[Lint tests unitaires]
 L --> T[Tests integration et contrats]
 T --> S[Scan dependances et image]
 S --> B[Build image et digest]
 B --> E[Deploiement staging]
 E --> V[Tests E2E et performance]
 V --> A{Approbation}
 A -->|Oui| P[Deploiement progressif]
 A -->|Non| R[Correction]
 P --> M{SLO conformes}
 M -->|Oui| F[Promotion]
 M -->|Non| Z[Rollback]
```

GitHub Actions : lint, typage, pytest, test contrat OpenAPI, intégration avec PostgreSQL/PostGIS, analyse secrets/dépendances et Trivy, SBOM, build signé par digest, staging, E2E, test migration, validation humaine, déploiement. Les migrations suivent expand/contract et doivent rester compatibles avec l'ancienne image pendant la période de retour arrière. Le pipeline modèle reste distinct du pipeline applicatif.

## 5.3 Déploiement en production
**Figure 6 — Déploiement progressif et retour arrière**

```mermaid
flowchart TD
 G[Gateway production] --> C[Champion stable]
 G -->|Trafic limite| N[Candidat canary]
 G -.->|Copie sans effet| S[Shadow]
 C --> D[(Predictions officielles)]
 N --> D
 S --> E[(Evaluation isolee)]
 C --> M[Monitoring]
 N --> M
 S --> M
 M --> A{Gates et approbation}
 A -->|OK| P[Promotion atomique]
 A -->|KO| R[Retour champion]
```

| Stratégie | Usage / conditions |
|---|---|
| Shadow | Évaluer candidat sur trafic miroir ; aucune écriture métier ni impact sur décision. |
| Canary | 5 % puis 25 % puis 100 % des zones affectées de façon stable ; vérifier erreurs, latence et données. |
| Blue/green | Deux versions prêtes, bascule proxy atomique ; adapté à Compose si capacité disponible. |
| Rollback | Restaurer digest et version modèle précédents, vérifier contrat et readiness, republier pointeur, auditer. |

Les sorties canary sont identifiées par version ; le classement batch officiel reste sur un champion unique jusqu'à promotion. Les métriques immédiates ne prouvent pas la qualité prédictive : l'évaluation shadow dure au moins un horizon complet, et l'observation des labels retardés conditionne la promotion finale. Durée indicative : 72 h + délai de validation, à fixer selon volume. Secrets injectés via fichiers protégés ou coffre ; rotation et séparation par environnement.

# 6. Conception MLOps

## 6.1 Cibles et features
Pour zone z et date de référence t, la cible y(z,t,h) est le nombre d'identifiants d'incidents distincts dont le premier événement pertinent survient dans ]t,t+h], avec horizon h de 24 ou 72 h. Seuls les événements finalement validés avant la date de maturation sont comptés. Le délai de maturation initial est 48 h après la fin de l'horizon ; vérifier ce délai sur les retards réels. Pour éviter les fuites, les features n'utilisent que des événements disponibles à t (`validated_at` et `received_at` ≤ t), selon la révision connue à t. Les corrections tardives ne réécrivent pas un snapshot historique.

| Famille | Variables proposées |
|---|---|
| Historique | Comptes distincts sur 1, 3, 7, 14 et 28 jours ; lags ; moyenne et pente |
| Récence | Temps depuis dernier incident, jours actifs, confirmations séparées |
| Calendrier | Jour semaine, week-end, mois ; jours fériés si calendrier validé |
| Géographie | Zone, voisins définis à l'avance, superficie ; agrégation sans identité |
| Qualité | Couverture ingestion, retard médian, valeurs manquantes, version amont |

Les photos, identités et jetons de récompense ne sont pas des features nécessaires. Les données externes (météo, événements, population) sont hors MVP ; leur disponibilité point-in-time et leur légitimité seront évaluées avant ajout.

## 6.2 Modèles et priorisation

| Modèle | Rôle | Justification |
|---|---|---|
| Moyenne mobile / naïf saisonnier | Baseline et secours | Simple, explicable, peu coûteux ; repli moyenne 7 jours si historique insuffisant |
| Régression de Poisson | Baseline statistique | Prévision non négative pour comptes ; contrôle surdispersion |
| LightGBM ou XGBoost (objectif Poisson) | Candidat global par horizon | Apprend non-linéarités et partage information entre zones ; CPU |
| Régression quantile | Intervalles 10e/90e percentiles | Contrôle couverture empirique et cohérence des bornes |

Choix initial : XGBoost CPU par horizon, seulement si le backtest bat la baseline. Quantiles via modèles séparés ou résidus temporels conformalisés avec calibration distincte ; intervalle absent si non validé. Contraindre prévisions et bornes à être non négatives, ordonner les quantiles et vérifier cohérence 72 h ≥ 24 h ; corriger par règle versionnée et mesurer son effet.

Score métier illustratif (0–100) : `100 * (0.6 * percentile_prevision + 0.3 * percentile_recence + 0.1 * percentile_tendance)` sur référentiel de zones comparables, fixé à partir du train ou du batch de référence versionné ; récence élevée = incident récent. Seuils : faible < 25, moyen 25–49, élevé 50–74, critique ≥ 75. Les poids et seuils ne sont pas appris ni validés ; revue métier obligatoire. L'état de confiance est séparé ; zone sans données suffisantes = `UNKNOWN`, pas priorité faible. La probabilité de débordement n'est publiée qu'après collecte de labels terrain et calibration validée.

## 6.3 Entraînement et validation
- Snapshot versionné (Parquet + DVC + stockage objet), manifeste avec SHA-256, source, cutoff, schéma, taux de rejet, couverture. Entraînement reproductible par Git SHA, image digest, lockfile, seed et paramètres.
- Découpage chronologique : train initial, validation par fenêtres glissantes (au moins 3 folds si historique suffisant), test final hors temps non utilisé pour le tuning. Purge des fenêtres dont les labels chevauchent la frontière, en tenant compte de h et du délai de maturation. Validation par zone et segment de couverture ; pas de split aléatoire.
- Métriques : MAE par zone/horizon, WAPE = somme des erreurs absolues / somme des observations (indéfinie si dénominateur nul), biais signé, couverture intervalle 80 %, erreur sur zones rares et rappel des zones à forte activité. Comparer à baseline sur mêmes périodes. Mesurer l'utilité opérationnelle du top-K avec opérateurs.
- Gate proposé : amélioration WAPE ≥ 5 % relatif quand défini, pas de dégradation MAE > 10 % sur segments suffisamment représentés, couverture intervalle 75–85 % si publiée, contrat et performance conformes. Si échantillon trop petit, baseline ou abstention ; seuils à confirmer.
- MLflow : run_id, dataset digest, features, métriques, artefacts, signature, model card, version immuable. Aliases `candidate` et `champion` ; stockage d'une référence précédente. Promotion après approbation indépendante. Ne charger que des artefacts de confiance vérifiés par digest ; sérialisation native du modèle privilégiée.

## 6.4 Surveillance et réentraînement

| Signal | Seuil initial / cadence | Action |
|---|---|---|
| Données invalides | > 2 % sur 24 h | Alerte data ; isoler erreurs |
| Fraîcheur | retard ingestion > 30 min | Alerte ; fallback si ≤ 24 h, sinon abstention |
| Dérive features | PSI ≥ 0,2 sur 2 fenêtres journalières, effectif ≥ 200 | Investigation ; lancer candidat si données fiables |
| Dérive de cible / concept | MAE + 20 % vs référence sur 7 jours de labels matures, effectif suffisant | Revue cause et entraînement candidat |
| Couverture intervalle | < 70 % sur fenêtre mature | Désactiver intervalle si confirmé ; recalibrer |
| Calendrier | Évaluation quotidienne ; entraînement hebdomadaire si nouvelles données suffisantes | Job candidat ; gates habituels |

PSI calculé avec bins de référence fixes et lissage ; dérive des entrées ne prouve pas une dérive de concept. Contrôler la disponibilité des labels et la participation citoyenne. Un événement de changement du schéma, des zones ou de la validation amont déclenche une revue. Le système conserve champion si candidat échoue. Enregistrer déclencheur, métriques, versions, approbateur, décision et rollback. Le monitoring de la qualité réelle de collecte reste conditionné à la vérité terrain.

# 7. Sécurité

| Contrôle | Conception |
|---|---|
| Identité | JWT signés via fournisseur ORO/OIDC, validation issuer, audience, exp et scopes ; rotation JWKS. Compte de service dédié pour ingestion et workers. |
| Autorisation | RBAC et contrôle d'accès zone par zone ; séparer consultation, entraînement, promotion, rollback et administration. |
| Réseau | TLS 1.2+ en transit ; services internes non exposés ; pare-feu ; mTLS si nécessaire entre hôtes. |
| Stockage | Volumes et sauvegardes chiffrés ; credentials distincts ; politique objet privée ; clé hors hôte. |
| Secrets | Aucun secret dans Git, image ou logs ; fichiers à permissions restreintes ou Vault ; rotation périodique et après incident. |
| Audit | Écriture append-only par rôle dédié, export périodique vers stockage à rétention verrouillée si disponible ; hash chaîné et contrôle d'intégrité. |
| API | Validation stricte, requêtes paramétrées, pagination et limites de corps, quotas, timeouts, protection SSRF, CORS restrictif. |
| Supply chain | Images non-root, SBOM, scans, signature, verrouillage des versions, dépendances approuvées. |
| Vie privée | Pas d'images, d'identité ni de localisation personnelle dans les logs ou features ; accès géographique contrôlé ; purge auditée. |

L'immutabilité forte nécessite un stockage WORM hors du contrôle de l'administrateur courant ; une table append-only seule ne suffit pas. Le cadre juridique camerounais, notamment la protection des données à caractère personnel, doit faire l'objet d'une revue habilitée avant mise en production (base légale, sous-traitants, transferts et droits). Aucune conformité juridique n'est attestée par ce document.

# 8. Observabilité et exploitation

| SLI / métrique | Objectif proposé | Alerte |
|---|---|---|
| Requêtes valides non-5xx / total valide | 99,5 % par mois | Burn rate budget d'erreur ; pager si soutenu |
| Latence gateway→API, inférence chaude | P95 ≤ 500 ms à 10 req/s | > 500 ms pendant 10 min |
| Batch | ≥ 99 % zones éligibles, ≤ 15 min / 1 000 zones | Échec ou dépassement |
| Ingestion | Retard ≤ 30 min | Retard > 30 min, source indisponible |
| ML | Dérive, MAE, WAPE, couverture, fallback | Seuils §6.4 |
| Système | CPU/RAM/disque, connexions, backup | Disque > 80 %, backup absent > 26 h |

Logs JSON (`ts`, `level`, `service`, `trace_id`, `job_id`, `model_version`, `error_code`) ; traces OpenTelemetry avec échantillonnage ; métriques Prometheus à cardinalité bornée, sans identifiants utilisateurs/zone comme labels. Dashboards Grafana : service API, qualité données, santé jobs, modèle/dérive, ressources, sauvegardes. Corréler les incidents par trace ID. Les métriques de labels retardés sont affichées avec date de maturité.

| Runbook | Procédure |
|---|---|
| Source indisponible | Confirmer état, vérifier checkpoint, réessayer avec backoff, marquer stale, informer métier, rejouer après reprise. |
| API lente / 5xx | Vérifier traces, DB, CPU, saturation, réduire trafic batch, redémarrer replica si nécessaire, contrôler SLI. |
| Dérive / mauvais candidat | Vérifier qualité amont, comparer segments, suspendre promotion, entraîner candidat si justifié. |
| Rollback | Suspendre promotion, repointer digest/version compatibles, reload atomique, smoke test, vérifier version et journaliser. |
| Perte DB / artefact | Isoler incident, restaurer backup et manifestes, vérifier intégrité, rejouer événements, mesurer RPO/RTO. |
| Incident sécurité | Révoquer identités, isoler, préserver preuves, notifier responsable, corriger et analyser obligations de notification. |

Rôles : exploitant de garde, responsable ML, responsable métier et sécurité. Sévérité P1 panne globale ou fuite présumée ; P2 dégradation ; P3 défaut mineur. Escalade et astreinte à confirmer. Post-mortem sans blâme avec actions, propriétaires et dates.

# 9. Choix technologiques

| Composant | Technologie proposée | Justification / alternative |
|---|---|---|
| API | FastAPI, Pydantic | OpenAPI, typage ; Flask ou Django REST |
| Gateway | Nginx | TLS, proxy, quotas ; Traefik |
| DB | PostgreSQL/PostGIS | Transactions, index spatiaux ; PostgreSQL seul si zone fournie |
| Data | Pandas, NumPy, Pandera, Parquet | Tabulaire CPU et schéma ; Polars, Great Expectations |
| ML | scikit-learn, XGBoost | Baselines et gradient boosting ; LightGBM |
| Tracking / registry | MLflow | Métriques, artefacts, versions ; registre interne |
| Data versioning | DVC | Manifestes et snapshots ; lakeFS |
| Orchestration | Prefect | Jobs et reprises ; Airflow ou cron + workers |
| Artefacts | MinIO / S3 compatible | API objet ; stockage objet managé |
| Drift | Evidently + métriques Python | Distribution et qualité ; alibi-detect |
| Observabilité | Prometheus, Grafana, Loki, OpenTelemetry | Standards et écosystème ; stack ELK |
| Conteneurs | Docker Compose puis Kubernetes | Simplicité MVP ; Podman, k3s |
| CI/CD | GitHub Actions, Trivy | Intégration Git ; GitLab CI |
| Tests | pytest, httpx, k6 | API, contrat et charge ; Locust |
| Secrets | Fichiers montés / Vault en évolution | Évite Git et variables affichées ; coffre managé |

Versions exactes à figer lors du prototype technique ; vérifier compatibilité, licences et coût d'exploitation avant choix définitif. Aucun service externe payant n'est requis en première phase, hors hébergement et sauvegarde.

# 10. Tests et validation

| Test | Scénario | Exigences / preuve |
|---|---|---|
| T01 Unitaire | Dates, zones, dédup, correction, features, score, absence de données | F01–F03, F07, F11 / A01–A03, A06 |
| T02 Intégration | PostgreSQL/PostGIS, source, checkpoint transactionnel, quarantaine | F01–F03 / A01–A03 |
| T03 Contractuel | OpenAPI et événements, champs, auth, versions, pagination | F04, F06, F11 / A04, A06 |
| T04 End-to-end | Ingestion → features → training → registry → API → batch | F04–F10 / A04–A07 |
| T05 Performance | 10 req/s pendant 30 min, batch 1 000 zones, profil mémoire | N01–N03 / A08 |
| T06 Sécurité | RBAC, jetons invalides, accès zone, injections, scans, secrets | N04, N05, N09 / A09, A12 |
| T07 Non-régression ML | Backtest point-in-time, baseline, segment, intervalles | N11 / A11 |
| T08 Drift | Injecter changement contrôlé de distribution et labels retardés | F09, N06 / A07 |
| T09 Résilience | Panne source, corruption artefact, restauration, rollback | F12, N08, N10 / A10 |
| T10 Gouvernance | Snapshot, Git SHA, digest, reproductibilité, audit, rétention | F08, F10, N07 / A07, A12 |
| T11 Terrain | Si observations réelles, évaluer calibration et coût opérationnel | F13 / A13 |

Les tests ML sont séparés des tests de code. Les fixtures incluent jours à zéro, trous de couverture, événements retardés, corrections après cutoff, zones nouvelles et changement de géométrie. Les résultats chiffrés de recette ne sont pas disponibles à la rédaction ; aucune performance n'est certifiée.

# 11. Décisions d'architecture (ADR)

| ADR | Contexte / décision | Conséquences |
|---|---|---|
| 001 | Peu de données métier : prévoir incidents, pas débordement réel | Proxy explicite ; collecte de vérité terrain requise |
| 002 | Budget et délai inconnus : API + workers modulaires sur Compose | Faible complexité ; HA à construire |
| 003 | Géographie : PostgreSQL/PostGIS et identifiants zones stables | Cohérence spatiale ; migration si découpage change |
| 004 | ML tabulaire CPU et baseline obligatoire | Coût réduit ; modèle avancé seulement si gain |
| 005 | MLflow + DVC + digest immuable | Reproductibilité ; stockage et gouvernance supplémentaires |
| 006 | Features partagées, snapshots point-in-time | Moins de skew et de fuite ; gestion du temps plus stricte |
| 007 | Champion/candidate, shadow/canary et approbation | Risque réduit ; promotion plus lente |
| 008 | Réduction des données et audit hors hôte | Protection accrue ; contrôle de rétention nécessaire |

# 12. Annexes

## 12.1 Glossaire

| Terme | Définition |
|---|---|
| MLOps | Pratiques de gestion du cycle de vie des modèles ML en production. |
| Feature / label | Variable d'entrée / cible observée. |
| Point-in-time | Reconstruction des informations disponibles à un instant de référence. |
| Champion / candidate | Modèle actif / modèle à évaluer. |
| Drift | Changement de distribution des données ou de relation entre variables et cible. |
| SLI / SLO / SLA | Indicateur / objectif / engagement contractuel de niveau de service. |
| RPO / RTO | Perte de données maximale visée / délai de restauration visé. |
| Canary / shadow | Trafic limité réel / copie du trafic sans effet métier. |
| ADR | Fiche de décision d'architecture. |

## 12.2 Hypothèses et références
Hypothèses H01–H08 du CDC reprises : ORO, historique validé sans labels terrain confirmés, volumes et seuils indicatifs, VPS CPU, horizons 24/72 h, batch quotidien, équipe et budget à préciser. Les choix de stack, rétention, score et promotion sont des propositions. Les interfaces amont, la version de zone et les modalités d'identité n'ont pas été confirmées.

Références techniques à consulter lors de l'implémentation : documentation officielle [FastAPI](https://fastapi.tiangolo.com/), [PostGIS](https://postgis.net/documentation/), [MLflow](https://mlflow.org/docs/latest/), [DVC](https://dvc.org/doc), [Prefect](https://docs.prefect.io/), [Evidently](https://docs.evidentlyai.com/), [Prometheus](https://prometheus.io/docs/), [OpenTelemetry](https://opentelemetry.io/docs/), [OWASP API Security](https://owasp.org/www-project-api-security/), [Mermaid](https://mermaid.js.org/). Ces liens sont des références de conception, non une vérification de compatibilité des versions.

## 12.3 Points à valider avec les parties prenantes
- Contrat amont, ID incident, délais de validation, annulations et géométrie des zones ; accès à l'historique et labels terrain.
- Cible et horizons, fréquence batch, définition métier des priorités, seuils, top-K et stratégie zones rares.
- Choix stack et hébergement, capacité CPU/disque, budget, calendrier, responsabilités et disponibilité des environnements.
- SLO et seuils MLOps, durée shadow/canary, validation et approbateurs ; politique de rollback.
- Sécurité, habilitations, conformité juridique, rétention et politique de sauvegarde ; recette finale et astreinte.
