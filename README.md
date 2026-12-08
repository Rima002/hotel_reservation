# Data Intelligence Platform – Réservations hôtelières

Projet d'informatique décisionnelle (Atelier avancé, 3ID, ENET'Com Sfax, 2026-2027).
Réalisé par **Rima Fourati** et **Adam Khabou**.

Le projet est une solution décisionnelle complète sur **Databricks / Delta Lake**, construite selon une architecture **Medallion (Bronze → Silver → Gold)**. Il analyse les **réservations hôtelières, les tarifs et l'attractivité selon la saisonnalité et la météo**.

---

## 1. Questions métier

- À quelle saison les hôtels sont-ils les plus demandés, et à quels prix ?
- Quels canaux de réservation provoquent le plus d'annulations ?
- La météo (température, pluie) influence-t-elle les réservations ?
- Quel hôtel rapporte le plus par chambre disponible (RevPAR) ?

---

## 2. Sources de données

| Rôle | Source | Format | Contenu |
|---|---|---|---|
| Source principale | [Hotel Booking Demand](https://www.kaggle.com/datasets/jessemostipak/hotel-booking-demand) (Kaggle) | CSV | 119 390 réservations de deux hôtels au Portugal (City Hotel à Lisbonne, Resort Hotel en Algarve), de juillet 2015 à août 2017 |
| Source complémentaire | [Open-Meteo Historical API](https://open-meteo.com/en/docs/historical-weather-api) | JSON via API REST (gratuite, sans clé) | Température moyenne et précipitations journalières |
| Référence | `data/hotels.json` (écrit par le groupe) | JSON | Ville, coordonnées GPS et nombre de chambres de chaque hôtel |
| Flux simulé | `notebooks/00_simulateur_reservations` | Lots CSV | Nouvelles réservations déposées en continu |

### `hotels.json`
- La valeur de `hotel` doit être **identique** à la colonne `hotel` du CSV, car elle sert de clé de jointure.
- `lat` / `lon` sont envoyées à l'API météo (Lisbonne et Faro).
- `nb_chambres` (City Hotel : 226, Resort Hotel : 187) a été **estimé avec `scripts/script.py`** : c'est le pic d'occupation observé, c'est-à-dire le nombre maximal de chambres occupées la même nuit par des réservations non annulées. Il sert au calcul du RevPAR.

### Problèmes de qualité de la source principale
- 31 994 lignes dupliquées et aucun identifiant de réservation.
- La date d'arrivée est découpée en 3 colonnes texte (`2015`, `July`, `1`).
- Le prix par nuit (`adr`) est parfois nul, une fois négatif, et contient une valeur aberrante (5 400 €).
- Des valeurs manquantes sont écrites en texte : `NA` (children), `NULL` (country, agent, company).
- Des catégories sont incohérentes : `Undefined` et `SC` désignent toutes deux l'absence de repas.
- Certains séjours sont incohérents : 0 nuit, ou 0 personne.

---

## 3. Arborescence du dépôt

```
projet/
├── README.md                                        # Ce fichier
│
├── data/                                            # Fichiers sources à déposer dans le volume raw_landing
│   ├── hotel_bookings.csv                           # Source principale : 119 390 réservations (Kaggle)
│   └── hotels.json                                  # Référence : ville, coordonnées, nb_chambres
│
├── notebooks/                                       # Notebooks Databricks, à importer dans le Workspace
│   ├── Préparation (à faire une seule fois).ipynb   # Crée incoming/, copie l'historique (une seule exécution)
│   ├── 00_simulateur_reservations.ipynb             # Génère des lots de nouvelles réservations (temps réel)
│   ├── 01_ingestion_bronze.ipynb                    # Tâche Ingestion_Bronze du workflow
│   ├── 02_transformation_silver.ipynb               # Tâche Transformation_Silver du workflow
│   ├── 03_aggregation_gold.ipynb                    # Tâche Aggregation_Gold du workflow
│   └── 04_vues_dashboard.ipynb                      # Vues SQL gold.v_* du dashboard
│
├── scripts/
│   └── script.py                                    # Estimation de nb_chambres (pic d'occupation), en local
│
└── livrables/
    ├── Rapport_Projet_Hotel_Groupe_Rima_Adam.pdf    # Rapport de synthèse
    ├── Compte rendu projet.docx                     # Captures d'écran (Unity Catalog, workflow, modèle, dashboard)
    └── Projet— Ingénierie de Données et Décisionnel.pdf   # Énoncé du projet
```

---

## 4. Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        S1["hotel_bookings.csv<br/>(source principale)"]
        S2["API Open-Meteo<br/>(source complémentaire)"]
        S3["hotels.json<br/>(référence)"]
        S4["Lots simulés<br/>reservations_*.csv"]
    end

    subgraph BRZ["🥉 BRONZE – données brutes"]
        B1["bronze.reservations"]
        B2["bronze.meteo"]
        B3["bronze.hotels"]
    end

    subgraph SLV["🥈 SILVER – nettoyé + enrichi"]
        V1["silver.reservations<br/>(+ météo du jour d'arrivée)"]
        V2["silver.meteo"]
        V3["silver.hotels"]
    end

    subgraph GLD["🥇 GOLD – schéma en étoile"]
        F["fact_reservations"]
        D1["dim_date"]
        D2["dim_hotel"]
        D3["dim_pays"]
    end

    subgraph BI["Restitution"]
        VW["Vues SQL gold.v_*"]
        DB["Dashboard_Hotel_Groupe_Rima_Adam"]
    end

    S1 -- "Auto Loader" --> B1
    S4 -- "Auto Loader" --> B1
    S2 -- "requests + pandas" --> B2
    S3 -- "spark.read.json" --> B3

    B1 --> V1
    B2 --> V2
    B3 --> V3
    V2 -- "jointure hôtel + date" --> V1

    V1 --> F
    V1 --> D1
    V1 --> D3
    V3 --> D2
    D1 --- F
    D2 --- F
    D3 --- F

    F --> VW --> DB
```

**Orchestration :** `Workflow_Hotel_ETL_Groupe_Rima_Adam` enchaîne `Ingestion_Bronze` → `Transformation_Silver` → `Aggregation_Gold`, tous les jours à 00:00 UTC, avec une alerte e-mail en cas d'échec.

> Le schéma ci-dessus est écrit en **Mermaid** : il s'affiche sous forme de diagramme sur GitHub, GitLab et dans l'aperçu Markdown de VS Code. Ailleurs, voici la version texte :

```
 SOURCES                 BRONZE                  SILVER                          GOLD                     BI
 ───────                 ──────                  ──────                          ────                     ──
 hotel_bookings.csv ─┐
                     ├─► bronze.reservations ──► silver.reservations ────────┬─► fact_reservations ──► vues gold.v_*
 lots simulés ───────┘   (Auto Loader)           (nettoyée + météo)          ├─► dim_date                   │
                                                        ▲                    └─► dim_pays                   ▼
 API Open-Meteo ─────►   bronze.meteo ─────────► silver.meteo                                           Dashboard
                                                 (jointure sur hôtel + date d'arrivée)
 hotels.json ────────►   bronze.hotels ────────► silver.hotels ──────────────► dim_hotel

 Orchestration : Ingestion_Bronze ──► Transformation_Silver ──► Aggregation_Gold   (quotidien 00:00 UTC + alerte e-mail)
```

| Besoin | Outil |
|---|---|
| Stockage et transformation | Databricks (Serverless), Delta Lake, Unity Catalog, PySpark |
| Ingestion | Auto Loader (`cloudFiles`) pour les réservations, Python `requests` + pandas pour l'API, `spark.read` pour le JSON |
| Orchestration | Databricks Workflows (Jobs) |
| Visualisation | Databricks SQL Dashboards |

---

## 5. Unity Catalog

| Objet | Nom |
|---|---|
| Catalogue | `tp_decisionnel_dbx_groupe_rima_adam` |
| Schémas | `bronze`, `silver`, `gold` |
| Volume | `bronze.raw_landing` (fichiers sources) |
| Sous-dossiers du volume | `incoming/` (fichiers lus par Auto Loader), `_checkpoints/` (suivi des fichiers déjà ingérés) |
| SQL Warehouse | Serverless Starter Warehouse |

---

## 6. Description des notebooks

### `Préparation (à faire une seule fois)`
Crée le dossier `incoming/`, y copie `hotel_bookings.csv` (l'historique devient le premier fichier lu par Auto Loader), puis supprime l'ancienne table `bronze.reservations`.
> ⚠️ **Ne jamais relancer ce notebook.** Il viderait Bronze, alors que le checkpoint considère les fichiers comme déjà lus. Pour repartir de zéro, il faut supprimer **aussi** le dossier `_checkpoints/`.

### `00_simulateur_reservations` : simulation en temps réel
- Tire au hasard 300 réservations de l'historique.
- Leur donne des **dates d'arrivée récentes** (entre J-90 et J-7, pour que la météo existe déjà dans l'archive) et des prix modifiés de -10 % à +30 %.
- Injecte des problèmes de qualité : 3 % de prix à 0, 3 % de pays `NULL`, 3 % de repas `Undefined`, 5 % de doublons.
- Dépose `reservations_AAAAMMJJ_HHMMSS.csv` dans `raw_landing/incoming/`. Chaque lot contient environ 315 lignes.

### `01_ingestion_bronze` : Partie 2
- **Réservations** : Auto Loader en mode `availableNow`. Seuls les nouveaux fichiers de `incoming/` sont ajoutés (mode append), le reste est ignoré grâce au checkpoint. Tout est lu en texte brut.
- **hotels.json** : lecture avec `spark.read.json` (multiLine).
- **Météo** : un appel à l'API Open-Meteo par hôtel, du 01/07/2015 jusqu'à aujourd'hui - 7 jours.
- **Colonnes techniques** ajoutées à chaque table :
  - `_ingestion_date` : horodatage du chargement ;
  - `_source_file` / `_source_api` : fichier (chemin complet) ou API d'origine ;
  - `_batch_id` : UUID unique par exécution.
- Tables produites : `bronze.reservations`, `bronze.hotels`, `bronze.meteo`.

### `02_transformation_silver` : Partie 3
| Problème | Transformation |
|---|---|
| Colonnes techniques | Supprimées (`_ingestion_date`, `_source_file`, `_source_api`, `_batch_id`, `_rescued_data`) |
| Doublons | `dropDuplicates()`, puis création de la clé `booking_id` |
| Types texte | `try_cast` vers INT / DOUBLE (renvoie NULL au lieu de planter sur `NA`) |
| Date en 3 colonnes | `arrival_date` en DATE (YYYY-MM-DD) ; `booking_date` = arrivée - `lead_time` |
| Prix vide, nul ou négatif | Ligne supprimée |
| Prix aberrant (> 1 000 €) | Ligne supprimée |
| `children` = NA | Remplacé par 0 (utilisé dans un calcul) |
| `country` = NULL | Remplacé par `UNK` (clé vers `dim_pays`, ne doit pas être vide) |
| `agent`, `company` = `"NULL"` | Remplacés par une vraie valeur NULL (absence normale) |
| `meal` = Undefined | Regroupé avec `SC` (sans repas) |
| 0 nuit ou 0 personne | Ligne supprimée |
| Météo | Date en DATE, pluie manquante → 0.0, indicateur `est_pluvieux` (> 1 mm) |

Colonnes calculées : `nb_nuits`, `nb_personnes`, `revenu` (= adr × nuits si la réservation n'est pas annulée), `mois`, `saison`.
**Enrichissement** : jointure avec la météo sur (hôtel, date d'arrivée), qui ajoute `temp_moy`, `pluie_mm` et `est_pluvieux`.
Tables produites : `silver.reservations`, `silver.meteo`, `silver.hotels`.

Bilan sur l'historique : 119 390 lignes brutes → 31 994 doublons supprimés → **85 585 réservations** en Silver.

### `03_aggregation_gold` : Partie 4 (schéma en étoile)
| Table | Clé | Contenu |
|---|---|---|
| `fact_reservations` | `booking_id` | FK `date_key`, `hotel_key`, `pays_key` ; mesures `is_canceled`, `lead_time`, `nb_nuits`, `nb_personnes`, `adr`, `revenu`, `temp_moy`, `pluie_mm`, `est_pluvieux` ; attributs `canal`, `segment`, `type_client`, `repas` |
| `dim_date` | `date_key` (DATE) | Calendrier complet : année, trimestre, mois, jour, week-end, saison |
| `dim_hotel` | `hotel_key` | Nom, ville, coordonnées, nombre de chambres |
| `dim_pays` | `pays_key` | Code pays ISO du client |

- **Relations** : contraintes `PRIMARY KEY` sur chaque table et `FOREIGN KEY` du fait vers les dimensions, déclarées dans Unity Catalog.
- **Optimisation** : `OPTIMIZE gold.fact_reservations ZORDER BY (date_key, hotel_key)`.
- La table de faits est supprimée au début du notebook, pour que les dimensions qu'elle référence puissent être recréées à chaque exécution.

### `04_vues_dashboard` : Partie 6
| Vue | Contenu |
|---|---|
| `gold.v_kpi_global` | Réservations, revenu total, ADR moyen, taux d'annulation |
| `gold.v_revpar_mensuel` | Revenu, ADR et RevPAR par hôtel et par mois |
| `gold.v_annulation_canal_saison` | Taux d'annulation par canal, saison et hôtel |
| `gold.v_impact_meteo` | Réservations, ADR et annulations par tranche de température et par temps (pluie/sec) |
| `gold.v_top_pays` | Top 10 des pays d'origine (réservations non annulées) |

Les vues lisent Gold en direct : il n'est pas nécessaire de relancer ce notebook après chaque exécution du workflow.

---

## 7. Orchestration (Partie 5)

**Job principal : `Workflow_Hotel_ETL_Groupe_Rima_Adam`** (Databricks Workflows, calcul Serverless)

```
Ingestion_Bronze  ──►  Transformation_Silver  ──►  Aggregation_Gold
(01_ingestion_bronze)  (02_transformation_silver)  (03_aggregation_gold)
```

- **Planification** : tous les jours à 00:00 UTC (cron `0 0 0 * * ?`).
- **Alerte** : e-mail en cas d'échec d'une tâche. Les tâches suivantes sont alors ignorées. Le mécanisme a été vérifié lors d'un vrai échec.

**Job secondaire : simulateur** (facultatif). Il lance `00_simulateur_reservations` toutes les heures (cron `0 0 * * * ?`). Il est séparé du job principal pour que celui-ci garde exactement les 3 tâches imposées.

---

## 8. Indicateurs (KPI)

| KPI | Formule |
|---|---|
| **ADR** (Average Daily Rate) | revenu ÷ nuits vendues |
| **RevPAR** (Revenue Per Available Room) | revenu ÷ (nb_chambres × jours du mois) |
| **Taux d'annulation** | réservations annulées ÷ total |

Principaux résultats sur l'historique : **85 585 réservations**, environ **23 M€** de revenu, ADR moyen de **105 €** et taux d'annulation de **27,9 %**.
- Le Resort Hotel est très saisonnier : son RevPAR culmine l'été.
- Le City Hotel est plus régulier.
- Les agences de voyage (TA/TO) annulent le plus.
- La demande se concentre sur les journées chaudes et sèches.
- Le Portugal, le Royaume-Uni et la France sont les premiers marchés.

---

## 9. Exécution pas à pas

1. **Unity Catalog** : créer le catalogue, les 3 schémas et le volume (voir section 5), puis démarrer le SQL Warehouse.
2. **Upload** de `data/hotel_bookings.csv` et `data/hotels.json` dans le volume `raw_landing`.
3. **Importer les notebooks** dans le Workspace Databricks (Workspace → Import) et les connecter à Serverless.
4. Exécuter **une seule fois** `Préparation (à faire une seule fois)`.
5. Exécuter dans l'ordre `01` → `02` → `03` → `04` (ou lancer le workflow avec **Run now**).
6. Créer le job **Workflow_Hotel_ETL_Groupe_Rima_Adam** (section 7) et le dashboard **Dashboard_Hotel_Groupe_Rima_Adam** à partir des vues `gold.v_*`.
7. *(Temps réel)* Lancer `00_simulateur_reservations` plusieurs fois, puis le workflow : les nouvelles réservations apparaissent dans Bronze (une ligne par fichier dans `_source_file`), puis dans le dashboard.

**Repartir de zéro** : supprimer `raw_landing/_checkpoints/` et la table `bronze.reservations`, puis relancer le workflow.

---

## 10. Limites

- `nb_chambres` est une estimation (pic d'occupation). La valeur absolue du RevPAR en dépend, mais pas son évolution.
- Le RevPAR est calculé sur le **mois d'arrivée** : un séjour à cheval sur deux mois est compté dans le mois d'arrivée.
- La météo est une mesure journalière par ville, au jour d'arrivée et non sur toute la durée du séjour.
- Les données simulées (300 réservations par lot) donnent un RevPAR 2026 faible. Sur la courbe, 2017 et 2026 sont reliés par une droite, car les années intermédiaires sont vides.
- Pistes d'amélioration : déclenchement du workflow à l'arrivée d'un fichier, dimensions historisées (SCD 2), chargement incrémental de Gold avec `MERGE`.
