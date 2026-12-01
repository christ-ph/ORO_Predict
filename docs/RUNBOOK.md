# Exploitation

- Démarrage : `docker compose up -d --build`; `docker compose ps`; `docker compose logs -f api worker scheduler`.
- Readiness 503 : vérifier la disponibilité PostgreSQL, existence d'un champion et artefacts. Entraîner puis promouvoir une version validée.
- Données manquantes : vérifier la couverture et les dates ; ne pas remplacer l'absence de données par zéro. Rejouer l'amont après correction.
- Dérive : consulter `/api/v1/monitoring/drift`, analyser le changement de politique de validation et les métriques retardées ; le candidat est entraîné sans promotion automatique.
- Rollback : `docker compose exec api python -m oro.cli rollback VERSION` ; confirmer la version via `/models/active` puis une prédiction. Les requêtes suivantes chargent l'alias actif ; les jobs déjà lancés gardent leur modèle.
- Job bloqué : arrêter le worker, vérifier qu'il ne tourne plus, `docker compose exec api python -m oro.cli recover-job ID`, redémarrer le worker. Un entraînement rejoué peut créer un nouveau candidat ; aucune promotion automatique.
- Sauvegarde : `bash scripts/backup.sh`, chiffrer l'ensemble et copier hors hôte. Tester une restauration en environnement isolé, jamais écraser la production pour un test. Restaurer `db.dump` dans une base vide (`pg_restore --exit-on-error -U oro -d oro`), et `artifacts.tar.gz` dans `/app/var`, avec propriétaire UID 10001. Vérifier SHA256SUMS, version active et readiness. RPO/RTO non mesurés.
- Monitoring : `bash scripts/monitoring.sh`. Alertes évaluées dans Prometheus ; pas de notification externe avant configuration Alertmanager. Renouveler le jeton limité metrics:read chaque semaine. Grafana : admin / valeur GRAFANA_ADMIN_PASSWORD de `.env`.
- Production : TLS via reverse proxy externe, IAM dédié, identités distinctes, secrets via coffre, sauvegarde chiffrée, contrôle accès au volume artefacts, scans et tests de charge. Les artefacts joblib sont du code exécutable à la désérialisation : ne jamais accepter un modèle téléversé par un client. Le registre local et son audit SQL ne constituent pas un coffre WORM ; exporter les journaux vers un stockage indépendant protégé.
