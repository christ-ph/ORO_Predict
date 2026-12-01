# ORO Predict — Waste Collection Prediction Service

Implémentation Python/Flask du noyau de prédiction et de son cycle MLOps. Les signalements déjà validés sont regroupés par incident et zone, agrégés dans le temps, puis exploités pour estimer le nombre d'incidents sur 24 h et 72 h. Le score de priorité (0–100) est une heuristique d'aide au ramassage, **pas une probabilité de débordement ni une mesure de tonnage**.

## 1. Démarrage rapide (Docker, recommandé sur VPS)

Prérequis : Docker Engine + plugin Compose, Python 3 côté hôte, curl et accès Internet pour télécharger les dépendances. Dans un environnement **de démonstration distinct** :

```bash
unzip ORO_prediction_Flask.zip
cd oro-prediction
bash scripts/demo_docker.sh
```

Le script génère les secrets, construit l'image, démarre PostgreSQL, Flask/Gunicorn et Nginx, crée 110 jours de données fictives sur 5 zones, entraîne un modèle, le promeut, lance les workers puis appelle l'API. La démonstration ne doit jamais être lancée sur la base réelle. Une exécution à minuit local peut choisir la référence de la veille avant 02h.

```bash
docker compose ps
curl http://127.0.0.1:8082/api/v1/health/live
curl http://127.0.0.1:8082/api/v1/health/ready
docker compose logs -f api worker scheduler
```

Le port 8082 est configurable par `ORO_PORT`. Le port est lié à localhost volontairement ; sur VPS, utiliser un tunnel SSH ou un reverse proxy TLS externe pour les appels distants. Aucune base de données n'est publiée.

## 2. Alternative sans Docker : Kali / Linux

Python 3.12 ou 3.13 recommandé. Ne pas installer pip globalement sur Kali.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
bash scripts/init_env.sh
set -a; source .env; set +a
python -m oro.cli init
python -m oro.cli demo
python -m oro.cli train > model-result.json
VERSION=$(python -c 'import json; print(json.load(open("model-result.json"))["version"])')
python -m oro.cli promote "$VERSION"
python -m oro.cli predict demo-zone-1 --horizon 24
python -m flask --app wsgi run --host 127.0.0.1 --port 8082
```

Dans deux autres terminaux (répéter `source .venv/bin/activate; set -a; source .env; set +a` dans chacun) :

```bash
python -m oro.cli worker
# dans le troisième terminal :
python -m oro.cli schedule
```

SQLite est utilisé en développement local. Docker Compose utilise PostgreSQL automatiquement. Le serveur Flask de développement ne doit pas être exposé en production. Pour Gunicorn en local : `gunicorn --bind 127.0.0.1:8082 --workers 1 --threads 4 wsgi:app`.

## 3. Tester l'API

Docker : générer un jeton de test (sur une instance de développement uniquement) :

```bash
TOKEN=$(docker compose exec -T api python -m oro.cli token --minutes 60)
```

Sans Docker : `TOKEN=$(python -m oro.cli token --minutes 60)`. Ne pas partager le jeton ; par défaut, il possède des droits administratifs pour faciliter la démo. En intégration, utiliser un jeton dédié avec scopes minimaux et liste de zones.

```bash
curl -sS -X POST http://127.0.0.1:8082/api/v1/predictions \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"zone_id":"demo-zone-1","horizon_h":24}'

curl -sS -H "Authorization: Bearer $TOKEN" \
  'http://127.0.0.1:8082/api/v1/priorities?horizon_h=24'

curl -sS -X POST http://127.0.0.1:8082/api/v1/batch-runs \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"horizon_h":72}'
```

Le batch renvoie un `job_id` ; interroger `/api/v1/jobs/ID` avec le même jeton. Le classement ne contient que les prédictions déjà calculées par le champion à la référence demandée ; il n'exécute pas une nouvelle prédiction automatiquement.

## 4. Routes principales

| Méthode | Route (préfixe `/api/v1`) | Scope |
|---|---|---|
| GET | `/health/live`, `/health/ready` | réseau interne, public sur localhost |
| POST | `/zones`, `/events`, `/coverage` | ingest:write |
| POST | `/sync-runs` | ingest:write |
| POST | `/predictions` | prediction:write |
| GET | `/predictions`, `/predictions/{id}`, `/priorities` | prediction:read |
| POST | `/batch-runs` | batch:write |
| GET | `/jobs/{id}`, `/batch-runs/{id}` | batch:read |
| POST | `/training-runs`, `/drift-runs` | ml:train |
| GET | `/models`, `/models/active`, `/monitoring/drift` | ml:read |
| POST | `/models/{version}/promotions` | ml:promote |
| POST | `/models/rollback` | ml:rollback |
| GET | `/audit` | audit:read |

`GET /metrics` hors préfixe est disponible sur le réseau interne avec `metrics:read` (pas par Nginx). Le contrat OpenAPI est `docs/openapi.json`.

## 5. Fonctionnement MLOps

```mermaid
flowchart LR
    A[ORO validation] --> I[Ingestion et contrôle]
    I --> Q[Quarantaine]
    I --> D[(SQL)]
    D --> F[Features temporelles]
    F --> T[Training et backtest]
    T --> R[Registre local]
    R --> P[Promotion autorisée]
    P --> M[Champion]
    F --> B[Inference Flask et batch]
    M --> B
    B --> D
    B --> O[Monitoring et audit]
    O --> T
```

- L'ingestion valide et déduplique les événements, conserve les révisions et distingue les jours couverts sans incident des jours manquants.
- Features : dernier jour, sommes 7/14/28 jours, jour de semaine, mois, estimations saisonnières 24/72 h. 28 journées complètes consécutives au minimum ; pour l'entraînement, au moins 30 dates exploitables après construction des features.
- Deux horizons : baseline saisonnière et Random Forest. Découpage chronologique train/validation/test avec purge des cibles chevauchantes. Le modèle ML est retenu seulement s'il améliore la WAPE de 5 % sur validation et test ; sinon baseline. Un candidat est refusé s'il dégrade la MAE du champion de plus de 5 % sur le jeu de comparaison. Les métriques de test utilisées pour le choix ne constituent pas une preuve prospective indépendante.
- Chaque entraînement stocke snapshot JSON, artefact joblib, métriques, version de features, version scikit-learn, empreintes et code source. L'alias actif est modifié uniquement par une action explicite de promotion ou rollback. Ne jamais désérialiser un modèle externe non fiable.
- Prévisions calendaires 24/72 h, référence à minuit Africa/Douala et disponibilité après 02 h (grâce pour les données du jour précédent) ; le début de l'horizon peut donc être déjà passé lors de la restitution. Le modèle n'utilise pas les incidents du jour cible dans ses features.
- Scheduler : synchronisation horaire si configurée, batch quotidien 24/72 h, drift quotidien, entraînement hebdomadaire ou sur dérive. PSI sur une fenêtre de 7 jours ; MAE/WAPE quand les labels ont maturé. Pas de promotion automatique.

## 6. Monitoring, test et intégration

```bash
bash scripts/monitoring.sh  # Docker, après démarrage
python -m pytest -q        # environnement local avec dépendances dev
```

Grafana sur localhost:3000, Prometheus sur localhost:9090. Voir `docs/RUNBOOK.md` pour sauvegarde, récupération des jobs et rollback. Les alertes locales ne sont pas envoyées à un destinataire externe sans Alertmanager.

Pour connecter la source réelle, transmettre `docs/INTEGRATION.md` à l'équipe de validation. Aucun accès à MongoDB ou à une API réelle n'est supposé. Ne pas inventer les dates de validation, les dates de couverture ni l'identifiant des incidents. Utiliser une base propre pour la production (un autre projet Compose, `docker compose -p oro-prod ...`, avec ses secrets et son port distincts).

## 7. Organisation du projet

```
oro/
  api.py          # API Flask, JWT, contrôles d'accès, métriques
  config.py       # Configuration
  db.py           # Schéma SQL, transactions, audit
  ingestion.py    # Validation, synchronisation, quarantaine
  features.py     # Agrégations et snapshot point-in-time
  ml.py           # Training, registre, prédiction, rollback
  jobs.py         # Worker, planification, drift
  cli.py          # Administration et import
  demo.py         # Générateur de données synthétiques
scripts/          # Installation, démo, backup, monitoring
 deploy/          # Nginx, Prometheus, Grafana
 tests/           # Tests noyau et HTTP Flask
 docs/            # CDC/CCT originaux, API, intégration, recette, runbook
 .github/         # Pipeline CI, audit et intégration PostgreSQL
```

## 8. État de validation

Le moteur, l'entraînement, le stockage SQLite, les batchs et le rollback ont été testés. Flask n'était pas disponible dans l'environnement de livraison ; installation bloquée. Les tests HTTP et Docker/PostgreSQL sont fournis mais non exécutés ici. Il faut les lancer dans le CI ou sur ton VPS avant d'annoncer la recette. Les choix de simplification par rapport au CCT, les fonctionnalités reportées et les objectifs de production non vérifiés sont listés dans `docs/RECETTE.md`. Le code n'est pas un déploiement de production certifié.
