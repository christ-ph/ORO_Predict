# État d'implémentation et écarts CDC/CCT

| Exigence | Réalisation |
|---|---|
| F01–F02 | Ingestion REST/JSONL/pull, validations, révisions, idempotence, quarantaine minimale |
| F03 | Agrégats journaliers, cutoff de disponibilité, snapshots et distinction zéro/manquant |
| F04–F07 | Flask, prédiction 24/72h alignée sur la journée locale, batch persistant, liste et classement |
| F08–F09 | Registre SQL + artefacts immuables par convention, SHA256, modèle champion, training planifié, drift PSI, comparaison baseline, approbation par rôle |
| F10–F12 | Audit SQL, erreurs structurées, abstention, rollback |
| F13 | Non réalisé, absence de vérité terrain ; score proxy uniquement |
| N01–N03 | Cibles non mesurées ; SQL de référence non optimisé à 1000 zones |
| N04–N05 | JWT HS256 scopes et zones, limites gateway, minimisation ; TLS/SSO et secrets de production à configurer |
| N06 | Prometheus, Grafana, logs JSON de requêtes ; traces distribuées, Loki et notifications externes à intégrer |
| N07 | Dépendances épinglées directes, CI, tests, documentation, initialisation SQL ; migrations évolutives à ajouter |
| N08–N10 | Script backup, reprise de job manuelle, rollback ; RPO/RTO et HA à tester, audit WORM et politique de rétention à mettre en place |
| N11 | MAE/WAPE globaux, split temporel purgé, baseline ; métriques par zone et calibration d'incertitude à compléter |

Écarts volontaires : Flask au lieu de FastAPI ; SQLAlchemy SQLite ou PostgreSQL sans PostGIS (zone déjà résolue) ; registre local au lieu de MLflow, scheduler/worker SQL au lieu de Prefect, PSI interne au lieu d'Evidently, stockage volume au lieu de MinIO. Déploiement Docker Compose mono-hôte plutôt que Kubernetes. Promotion directe et rollback, pas de canary/shadow automatisés. CI build/test/scan, pas de déploiement distant sans hôte et secrets. La disponibilité de PostgreSQL, Docker et les routes Flask restent à vérifier dans l'environnement cible. La source réelle ORO et ses contrats ne sont pas fournis.

Le modèle est une prévision de comptage de signalements regroupés en incidents, pas de remplissage ou date de ramassage. La prévision journalière de minuit est calculée après une grâce de 2 h (données antérieures à minuit uniquement, éventuellement reçues jusqu'à 02h). Elle ne doit pas être présentée comme une prévision glissante de 24 h depuis chaque appel. `interval_80` est nul : aucune incertitude calibrée n'est produite. La comparaison au champion sur un test récent peut inclure des dates connues du champion et n'est pas une preuve indépendante ; prévoir un test prospectif avant production. Les seuils de priorité et de dérive nécessitent validation métier.

## Exécution locale réalisée dans l'environnement de livraison

19 tests du noyau passent, 1 module de tests HTTP ignoré car Flask indisponible et installation réseau impossible. Voir `tests/test_api.py` (6 scénarios) et workflow CI. Aucun test d'intégration Docker/PostgreSQL exécuté dans cet environnement. Aucun résultat de performance ou de qualité sur données réelles. Ne pas confondre ce MVP fonctionnel côté noyau avec une recette production complète.
