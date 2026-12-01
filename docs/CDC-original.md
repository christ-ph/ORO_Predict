---
title: "Cahier des charges — ORO"
version: "0.1"
date: "2026-11-28"
---

# 1. Identification et historique

| Version | Date | Auteur | Statut |
|---|---|---|---|
| 0.1 | 28/11/2026 | Équipe ORO (responsable à désigner) | Projet pour validation |

**Objet :** spécification des besoins du microservice de prédiction du ramassage. Ce document définit les obligations attendues, non les modalités d'implémentation. Les seuils chiffrés sont des cibles proposées et non des résultats de mesures.

# 2. Contexte et présentation

## 2.1 Problématique métier
ORO permet aux citoyens de signaler des dépôts sauvages et des bacs pleins. La validation amont traite la pertinence de la photo, de la localisation et du regroupement par zone. Le service de prédiction intervient uniquement après cette validation. La collecte aujourd'hui essentiellement réactive doit être mieux anticipée grâce à l'historique des incidents, afin de prioriser les interventions dans un contexte de ressources limitées.

## 2.2 Objectifs et périmètre
- Prévoir le nombre d'incidents distincts validés par zone à 24 h et 72 h, avec estimation d'incertitude lorsque possible.
- Produire un classement opérationnel et un indice de priorité explicable, avec état de fraîcheur et de confiance.
- Assurer la traçabilité complète des données, des versions de modèles et des décisions de déploiement.
- Réduire le délai de détection des zones à risque et aider les responsables à allouer les moyens de collecte.

| Inclus | Exclu |
|---|---|
| Ingestion, qualité, agrégation temporelle et géographique | Validation initiale des photos, GPS et confirmations |
| Prévision, API, batch, classement et suivi MLOps | Optimisation d'itinéraires, affectation de camions, exécution des tournées |
| Audit, sécurité, exploitation, rollback | Mesure physique de remplissage sans capteur ; suivi individuel des citoyens |
| Évolution vers données de collecte réelles | Décision automatique de collecte sans contrôle métier |

**Limite fondamentale :** des signalements validés mesurent une activité de déclaration, influencée par la participation citoyenne. Sans observations de remplissage ni historique des interventions, la probabilité de débordement et la date optimale de ramassage ne sont pas directement identifiables. L'indice de priorité initial est un proxy, non une probabilité calibrée. L'absence de signalement ne prouve pas l'absence de déchets.

# 3. Acteurs et parties prenantes

| Acteur | Responsabilités | Pouvoir de décision |
|---|---|---|
| Responsable métier / municipalité | Définir zones, priorités, coût des erreurs et règles de collecte | Valide la pertinence métier |
| Opérateur de collecte | Consulter priorités, confirmer interventions et anomalies | Décision finale de tournée |
| Équipe ORO amont | Fournir événements validés, corrections et identifiants stables | Contrat source |
| Data engineer | Ingestion, contrôles qualité, agrégats, snapshots | Qualité des données |
| Data scientist | Features, cibles, entraînement, évaluation, documentation modèle | Recommande un candidat |
| MLOps / DevOps | CI/CD, registre, monitoring, rollback, sauvegardes | Autorise techniquement la promotion |
| Responsable sécurité / données | Habilitations, rétention, incident, conformité | Visa sécurité et confidentialité |
| Chef de projet / encadreur | Arbitrage périmètre, délai et recette | Acceptation finale |

# 4. Exigences fonctionnelles

Les exigences P1 sont indispensables à la recette initiale ; P2 constitue une évolution conditionnée par les données et les ressources.

| ID / priorité | Exigence | Résultat vérifiable |
|---|---|---|
| F01 / P1 | Ingérer uniquement les événements validés et leurs corrections, avec reprise sur incident. | Aucun événement perdu ni doublon après rejeu. |
| F02 / P1 | Contrôler identifiants, schéma, horodatage, coordonnées, statut et cohérence des zones. | Rejet motivé en quarantaine ; métriques qualité. |
| F03 / P1 | Agréger par zone et période ; distinguer confirmations et incidents ; préserver les périodes manquantes. | Features reproductibles à date de référence. |
| F04 / P1 | Prédire à la demande les incidents futurs à 24 h / 72 h. | Prévision, horizon, modèle, fraîcheur et incertitude ou indisponibilité explicite. |
| F05 / P1 | Générer des prédictions par lots pour les zones actives toutes les 24 h. | Job idempotent ; statut, couverture et échecs consultables. |
| F06 / P1 | Restituer les prédictions via API paginée et filtrable par zone et horizon. | Contrat API documenté, accès autorisé, résultat persisté. |
| F07 / P1 | Classer les zones par priorité et fournir les facteurs dominants. | Ordre déterministe et libellés métier ; indice non présenté comme probabilité. |
| F08 / P1 | Versionner modèle, données, code, paramètres et schéma de features. | Toute prédiction associée à une version immuable. |
| F09 / P1 | Déclencher le réentraînement planifié ou sur alerte de dérive, avec validation et approbation. | Candidat isolé ; aucune promotion automatique non autorisée. |
| F10 / P1 | Journaliser ingestion, inférence, changements de modèle et actions privilégiées. | Corrélation par identifiant, acteur, date et résultat. |
| F11 / P1 | Traiter zones nouvelles, données périmées, indisponibilité et erreurs de contrat. | Fallback identifié ou absence de prévision motivée ; jamais de zéro implicite. |
| F12 / P1 | Restaurer une version de modèle antérieure compatible et conserver l'historique. | Rollback testé ; version active vérifiable. |
| F13 / P2 | Estimer le besoin réel de collecte et la probabilité de débordement si des observations fiables existent. | Cible métier validée, calibration mesurée et test prospectif. |

# 5. Exigences non fonctionnelles

| ID | Domaine | Cible initiale proposée / mesure |
|---|---|---|
| N01 | Performance | P95 ≤ 500 ms pour inférence chaude de zone, à 10 requêtes/s, hors réseau client ; batch ≤ 15 min pour 1 000 zones. |
| N02 | Disponibilité | SLO mensuel 99,5 % des requêtes valides servies sans erreur 5xx, mesuré à la gateway ; pas de SLA contractuel validé. |
| N03 | Capacité | 10 000 événements/jour, 1 000 zones, extensible horizontalement ; test de charge requis. |
| N04 | Sécurité | TLS, identité interservices, RBAC, secrets hors Git, accès administratif séparé, refus par défaut. |
| N05 | Confidentialité | Minimiser les données ; aucune photo ni identité citoyenne nécessaire à la prédiction ; rétention limitée. |
| N06 | Observabilité | Logs structurés, métriques, traces et alertes ; couverture des étapes MLOps et du service. |
| N07 | Maintenabilité | Contrats versionnés, tests CI, documentation, procédures de mise à jour et dépendances épinglées. |
| N08 | Sauvegarde | RPO 24 h, RTO 4 h proposés ; sauvegardes chiffrées hors hôte et test de restauration trimestriel. |
| N09 | Conformité | Validation juridique locale, droits d'accès et d'effacement selon applicabilité, registre de traitement et sous-traitants. |
| N10 | Résilience | Reprises bornées, idempotence, timeouts, rollback modèle ≤ 5 min sous conditions nominales. |
| N11 | Qualité ML | Comparer au baseline saisonnier sur découpage temporel ; MAE, WAPE et performance par zone ; pas de promotion si dégradation importante. |

# 6. Contraintes techniques et organisationnelles

| Domaine | Contrainte / proposition |
|---|---|
| Stack | Python, API REST, PostgreSQL/PostGIS, outillage MLOps open source ; aucune technologie imposée confirmée. |
| Infrastructure | VPS Linux ou serveur interne en première phase ; haute disponibilité en phase suivante si financée. |
| Environnements | Dev, staging et prod isolés par réseau, données, identités et secrets. |
| CI/CD | Git, revue, tests, scans, images immuables, approbation avant production. |
| Données | Événements UTC, zone stable, corrections versionnées, accès lecture à la source ou API dédiée. |
| Ressources | CPU privilégié ; GPU non requis pour le modèle tabulaire initial. Budget et date de livraison à confirmer. |
| Gouvernance | Validation du contrat amont, des métriques et des seuils par les équipes métier et technique. |

# 7. Critères d'acceptation

| ID | Scénario / procédure | Résultat attendu |
|---|---|---|
| A01 | Injecter 100 événements valides, rejouer et corriger 10 événements. | 100 identifiants uniques ; corrections historisées ; aucun double comptage. |
| A02 | Injecter statut invalide, GPS hors domaine, date incohérente et zone inconnue. | 100 % des cas injectés détectés ; quarantaine avec motif. |
| A03 | Rejouer un snapshot et comparer les features ; injecter une donnée future. | Résultats déterministes ; aucune fuite du futur. |
| A04 | Appeler l'API avec zone connue, inconnue et source périmée. | Contrat respecté ; erreurs ou fallback explicite, audit lié à la version. |
| A05 | Exécuter le batch deux fois sur même référence, horizon et version. | Pas de doublon ; ≥ 99 % des zones éligibles traitées ; échecs signalés. |
| A06 | Tester classement, égalités, pagination et horizons. | Ordre stable et justification disponible ; aucune ambiguïté sur le proxy. |
| A07 | Entraîner deux candidats, simuler dérive, refuser un mauvais candidat. | Registre et audit complets ; champion inchangé en cas de refus. |
| A08 | Test 10 req/s sur 30 min et batch de 1 000 zones. | P95 ≤ 500 ms ; 5xx ≤ 0,5 % ; batch ≤ 15 min. |
| A09 | Tenter accès sans jeton, rôle incorrect et jeton expiré ; scanner l'image. | 401/403 ; aucun secret exposé ; aucune vulnérabilité critique non traitée. |
| A10 | Simuler perte source, arrêt API et panne du modèle ; restaurer backup. | Alertes et reprise ; RPO/RTO mesurés ; rollback ≤ 5 min. |
| A11 | Backtest temporel, comparaison baseline, revue des zones peu couvertes. | WAPE amélioré d'au moins 5 % relatif si baseline non nul et volume suffisant ; sinon baseline maintenu et motif documenté. |
| A12 | Examiner rétention, audit, droits et documentation d'exploitation. | Approbation sécurité et métier ; runbooks exécutables. |
| A13 | Si données terrain disponibles, tester calibration et qualité de prédiction réelle. | Seuils définis avec le métier avant mise en service de F13. |

# 8. Risques et hypothèses

| Risque | Impact / probabilité estimés | Mesure de maîtrise |
|---|---|---|
| Signalements biaisés par la participation | Élevé / élevée | Indice proxy, couverture, revue par zone ; collecte de vérité terrain. |
| Historique court et zones rares | Élevé / élevée | Baseline, modèle global, abstention, pilote. |
| Fuite temporelle ou double comptage | Élevé / moyenne | Snapshots point-in-time, tests et regroupement incidents. |
| Dérive après changement de politique de validation | Élevé / moyenne | Version de validation, alerte, revue et réentraînement. |
| Panne VPS ou perte des données | Élevé / moyenne | Backup hors hôte, runbook, évolution HA. |
| Accès abusif ou fuite géographique | Élevé / moyenne | Minimisation, RBAC, TLS, audit, revue juridique. |
| Échéance académique courte | Moyen / élevée | MVP CPU et composants mutualisés ; prioriser P1. |

## 8.1 Hypothèses de cadrage

| ID | Hypothèse à confirmer |
|---|---|
| H01 | Projet ORO, équipe Master 1 Informatique, Cameroun ; municipalités et collecteurs comme destinataires potentiels. |
| H02 | Source : historique des signalements validés, ID, zone, temps, statut ; ID d'incident distinct et corrections souhaités. |
| H03 | Aucun historique fiable de collecte ou de remplissage n'est confirmé ; F13 reportée. |
| H04 | 10 000 événements/jour, 1 000 zones ; historique souhaité ≥ 12 semaines, idéalement 12 mois pour saisonnalité annuelle. |
| H05 | Horizons 24 h/72 h, batch quotidien à 02 h locale, API synchrone, revue dérive quotidienne. |
| H06 | VPS Linux CPU, logiciels open source ; budget, échéance et propriétaire infrastructure non communiqués. |
| H07 | SLO, RPO/RTO, rétention, seuils de qualité proposés sans engagement contractuel. |
| H08 | Application du cadre légal camerounais à vérifier par responsable habilité ; aucune conformité certifiée. |

# 9. Livrables attendus

| Livrable | Contenu / preuve |
|---|---|
| L01 | Code source, README, configuration d'exemple, migrations et images conteneurs. |
| L02 | OpenAPI, contrats événements, dictionnaire de données et exemples. |
| L03 | Pipelines ingestion, validation, features, training, batch, déploiement et monitoring. |
| L04 | Baseline, candidat, model cards, rapports de backtest et registre MLflow. |
| L05 | CI/CD, tests, SBOM, rapports de sécurité et performance. |
| L06 | Dashboards, alertes, runbooks, backup et preuve de rollback. |
| L07 | Cahier de conception, ADR, procès-verbal de recette et risques résiduels. |

# 10. Matrice de traçabilité

| Exigence | Composant cible | Acceptation |
|---|---|---|
| F01, F02 | Ingestion, validation, quarantaine | A01, A02 |
| F03 | Prétraitement et snapshots | A03 |
| F04, F06, F11 | API, inférence, stockage | A04 |
| F05 | Orchestrateur et batch | A05 |
| F07 | Priorisation et restitution | A06 |
| F08, F09 | Registre, entraînement, monitoring | A07, A11 |
| F10 | Audit et logs | A04, A07, A12 |
| F12 | Déploiement et registre | A10 |
| F13 | Modèle supervisé terrain (évolution) | A13 |
| N01, N02, N03 | Gateway, API, workers | A08, A10 |
| N04, N05, N09 | IAM, stockage, gouvernance | A09, A12 |
| N06, N07 | Observabilité, CI/CD | A07, A12 |
| N08, N10 | Backup, restauration, rollback | A10 |
| N11 | Évaluation ML | A11 |

## Points à valider avec les parties prenantes
- Nom, responsables, utilisateurs et périmètre de la recette ; disponibilité des données réelles de collecte et des identifiants d'incidents.
- Contrat d'échange, période historique, volume réel, définition des zones et traitement des corrections.
- Horizons, fréquence, règles de priorité, seuils et coût métier des erreurs ; niveaux d'abstention.
- Hébergement, capacité, budget, échéance, SLO, rétention et obligations juridiques.
- Procédure d'approbation modèle, critères de recette, responsables d'exploitation et d'astreinte.
