# Green-Compute : où lancer un entraînement GPU ?

Projet final (Capstone) du bootcamp Data Engineering (Data Maroc Bootcamps).

## Problème

Un entraînement GPU de plusieurs jours doit être placé sur l'un de 5 sites (3 au Maroc : Dakhla, Tanger, Rabat ; 2 en France : Marseille, Paris). Le meilleur site dépend de trois critères qui évoluent dans le temps : le **coût** de l'énergie, l'**empreinte carbone** et le **risque** (chaleur, eau). Ce projet construit un pipeline de données qui répond à ces questions à partir d'une prévision météo rechargée régulièrement.

## Source de données : Open-Meteo

Prévisions météo horaires pour les 5 sites (7 jours x 24 h x 5 sites = 840 lignes). Choix : source légale et accessible sans clé, stable, riche en variables (température, rayonnement solaire, vent), et dont les valeurs **changent dans le temps** (ce qui rend le pipeline et le snapshot utiles). Ce sont des prévisions, pas des mesures.

Autres données (fichiers YAML versionnés dans `collect/config/`) : attributs des sites, tarifs du kWh, intensité carbone par pays (Ember 2026 via Our World in Data, données 2025).

## Architecture

![Architecture Green-Compute](docs/architecture.png)

- Datasets BigQuery : `landing`, `curated`, `snapshots`, `marts` (europe-west1).
- Bucket de dépôt : `green-compute-capstone-green-landing-raw`.
- Le DAG enchaîne la collecte puis `dbt build` : si un test dbt échoue, la tâche `dbt_build` échoue. 



## Sites candidats (hypothèses de modélisation)

Attributs fixes, versionnés dans `collect/config/sites.yaml`. Capacités, latences, PUE nominaux, seuils thermiques et indices de stress hydrique sont des **hypothèses de modélisation**, pas des mesures. Les GPU disponibles sont simulés.

| Site | Pays | Capacité GPU | Latence vers Paris (ms) | PUE nominal | Seuil thermique (°C) | Stress hydrique |
|---|---|---|---|---|---|---|
| Paris | France | 512 | 1,5 | 1,25 | 28 | 0,35 |
| Marseille | France | 384 | 11 | 1,22 | 31 | 0,55 |
| Tanger | Maroc | 256 | 28 | 1,24 | 32 | 0,65 |
| Rabat | Maroc | 256 | 33 | 1,26 | 33 | 0,72 |
| Dakhla | Maroc | 320 | 52 | 1,18 | 35 | 0,88 |

## Modèle de données

- **Grain du fait** `marts.fct_site_hourly` : un site x une heure (840 lignes = 5 sites x 168 h).
- **Clés** : `forecast_sk`, `site_sk`, `country_sk`, `date_sk`.
- **Dimensions** : `dim_site` (5 lignes), `dim_country` (2 lignes) et `dim_date` (calendrier).
- **Snapshot SCD2** `snap_sites` : historise les changements de `gpu_capacity` et `kwh_cost_eur` (`gpu_available` est exclu car simulé). Démonstration : le tarif de Paris (`par-01`) passe de 0,145 à 0,168 EUR/kWh, l'ancienne version est fermée et le snapshot passe de 5 à 6 lignes. Ce changement est **provoqué** pour la démonstration.

Mesures calculées dans les couches `curated` et `marts` :

- PUE effectif = PUE nominal + max(0, (T - 22) x 0,015), avec T la température en °C.
- `energy_kwh_per_gpu_hour` = 0,7 x PUE effectif (0,7 kW par GPU H100).
- `water_risk` = 0,6 x stress hydrique + 0,4 x borne(0, 1, (T - 25) / 15).
- Colonnes `cost_eur_per_gpu_hour`, `co2_a_g_per_gpu_hour` et `co2_b_g_per_gpu_hour` : coût et CO2 par GPU-heure, selon deux scénarios carbone (A : valeurs Ember 2026 via Our World in Data, B : 30 g/kWh, hypothèse).

## Tests

`dbt build` exécute 10 modèles, 1 snapshot et 20 tests, soit **31 éléments** (PASS=31 WARN=0 ERROR=0). Dans Airflow, la tâche `dbt_build` n'a pas de nouvelle tentative (`retries=0`) : un test en échec fait échouer la tâche.

**Fraîcheur de la source** : `dbt source freshness` contrôle la colonne `collected_at` de `landing.site_hourly_forecast` (alerte après 12 h, erreur après 24 h ; seuils choisis pour ce projet, pas fournis par le cahier). Dernier résultat : PASS. Ce contrôle n'est pas lancé par le DAG. Commande, depuis `transformation\dbt` : `dbt source freshness --profiles-dir .`

## Déploiement

**1. Authentification et projet** (facturation active, budget avec alertes à 50, 90 et 100 %)

    gcloud auth login
    gcloud auth application-default login
    gcloud config set project green-compute-capstone
    gcloud auth application-default set-quota-project green-compute-capstone
    gcloud services enable bigquery.googleapis.com storage.googleapis.com

**2. Bucket et datasets** (région europe-west1)

    gcloud storage buckets create gs://green-compute-capstone-green-landing-raw --location=europe-west1 --default-storage-class=STANDARD
    bq --location=europe-west1 mk --dataset green-compute-capstone:landing
    bq --location=europe-west1 mk --dataset green-compute-capstone:curated
    bq --location=europe-west1 mk --dataset green-compute-capstone:snapshots
    bq --location=europe-west1 mk --dataset green-compute-capstone:marts

**3. Environnement Python**

    python -m venv .venv
    .\.venv\Scripts\Activate.ps1
    pip install -r collect\requirements.txt
    pip install dbt-core==1.13.0b1 dbt-bigquery==1.12.4 "python-dotenv>=1.2"

**4. Collecte** (depuis la racine) : un CSV par exécution dans `forecast/`, puis rechargement de `landing.site_hourly_forecast` (840 lignes).

    $env:GCP_PROJECT_ID = "green-compute-capstone"
    python collect\main.py

**5. Transformation dbt** (depuis `transformation\dbt`)

    cd transformation\dbt
    $env:GCP_PROJECT_ID = "green-compute-capstone"
    dbt build --profiles-dir .

Résultat attendu : `PASS=31 WARN=0 ERROR=0`. Si Airflow a tourné entre-temps, ajouter `--no-partial-parse` (cache d'analyse écrit par Docker). Une analyse se lance avec `dbt show --select <nom> --output json --profiles-dir .`. Revenir ensuite à la racine (`cd ..\..`).

**6. Airflow (Docker, local)** (depuis la racine)

    Copy-Item transformation\.env.example transformation\.env
    docker build -t green-compute-airflow .\transformation
    docker compose -f transformation\docker-compose.yml up -d

Remplacer dans `transformation\.env` les deux valeurs `remplacer-par-une-valeur-aleatoire` par des chaînes aléatoires. L'interface est sur http://localhost:8082 (le port est réglé dans `docker-compose.yml`, à changer s'il est déjà pris), utilisateur `admin`. Le mot de passe est généré par Airflow :

    docker compose -f transformation\docker-compose.yml exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated

Activer le DAG `green_compute_pipeline` (toutes les 6 h : `collect` puis `dbt_build`) ou le lancer à la main. Les identifiants gcloud de l'utilisateur sont montés en lecture seule dans le conteneur : aucune clé n'est stockée dans le dépôt.

## Résultats : questions Q1 à Q4

Chiffres calculés le 2 décembre 2026 après les deux dernières exécutions du DAG. Ils **changent à chaque rechargement de la prévision** (surtout pour Dakhla, seul site assez chaud, dans la prévision de ce jour, pour faire varier le PUE et le risque hydrique). Les requêtes sont dans `transformation/dbt/models/analyses/`. Les deux scénarios carbone sont A (valeurs Ember 2026, cycle de vie) et B (30 g/kWh, hypothèse).

### Q1 : quel site est le moins cher et le moins carboné ? (moyenne sur 168 h, par GPU-heure)

| Site | Coût EUR/GPU-h | CO2 A g/GPU-h | CO2 B g/GPU-h | Risque hydrique |
|---|---|---|---|---|
| Dakhla | 0,0654 | 499,9 | 25,2 | 0,538 |
| Tanger | 0,0799 | 517,3 | 26,0 | 0,390 |
| Rabat | 0,0838 | 525,7 | 26,5 | 0,432 |
| Marseille | 0,1178 | 35,4 | 25,6 | 0,330 |
| Paris | 0,1470 | 36,2 | 26,3 | 0,210 |

Dakhla est le moins cher (environ 55,5 % de moins que Paris). Marseille est le moins carboné en A. **Aucun site n'est à la fois le moins cher et le moins carboné en A.** En B, Dakhla (25,2) et Marseille (25,6) sont presque à égalité. Dakhla est aussi le site le plus risqué sur l'eau. Paris est calculé avec le tarif de la démonstration SCD2 (0,168 EUR/kWh).

### Q2 : y a-t-il des alertes thermiques sur les 48 premières heures de la prévision ?

| Site | Heures d'alerte | Température max (°C) | Seuil (°C) |
|---|---|---|---|
| Paris | 0 | 9,6 | 28 |
| Marseille | 0 | 15,0 | 31 |
| Tanger | 0 | 19,7 | 32 |
| Rabat | 0 | 20,3 | 33 |
| Dakhla | 0 | 30,7 | 35 |

Aucun dépassement dans cette fenêtre. La marge la plus faible est celle de Dakhla (4,3 °C).

### Q3 : entraîner 64 GPU H100 pendant 48 h (0,7 kW par GPU, soit 44,8 kW) : Paris ou Dakhla ?

| Site | kWh | Coût EUR | CO2 A kg | CO2 B kg |
|---|---|---|---|---|
| Dakhla | 2593,72 | 202,31 | 1545,86 | 77,81 |
| Paris | 2688,00 | 451,58 | 111,28 | 80,64 |

Dakhla économise 249,27 EUR (environ 55 %) et consomme environ 3,5 % d'énergie de moins. Mais elle émet 1434,58 kg de CO2 de plus en scénario A (environ 13,9 fois plus) et n'économise que 2,83 kg en B (environ 3,5 %). À Paris, le PUE effectif est de 1,25 sur toute la fenêtre (températures sous 22 °C). Cette analyse ne tient pas compte des GPU disponibles (simulés) ni de la latence.

### Q4 : répartition de l'énergie et du CO2 entre les sites (1 GPU actif en continu pendant 168 h, total 725,38 kWh)

| Site | kWh | Part énergie | Part CO2 A | Part CO2 B |
|---|---|---|---|---|
| Rabat | 148,18 | 20,4 % | 32,6 % | 20,4 % |
| Paris | 147,00 | 20,3 % | 2,2 % | 20,3 % |
| Tanger | 145,82 | 20,1 % | 32,0 % | 20,1 % |
| Marseille | 143,47 | 19,8 % | 2,2 % | 19,8 % |
| Dakhla | 140,91 | 19,4 % | 31,0 % | 19,4 % |

Les 3 sites marocains représentent 95,6 % du CO2 en scénario A. En B, les parts de CO2 sont égales aux parts d'énergie (même intensité carbone partout).

Le résultat carbone dépend du scénario : c'est une **analyse de sensibilité**, pas une prédiction.

## Démo de l'agent (page index.html)

Démo facultative : une page web envoie une question à l'agent Google ADK, qui interroge  BigQuery (marts et snapshots). Le modèle rédige la réponse. Ses chiffres ne sont sûrs que quand il utilise son outil de recommandation, et il peut parfois répondre avec une erreur. Les résultats vérifiés sont ceux de la section Résultats.

Installation de l'agent (hors Docker, versions utilisées pour le test) :

    pip install google-adk==2.15.1 google-cloud-bigquery==3.26.0

Créer ensuite le fichier `agent\green_compute_agent\.env` avec une clé gratuite de Google AI Studio :

    GOOGLE_GENAI_USE_VERTEXAI=FALSE
    GOOGLE_API_KEY=ta-cle-google-ai-studio

Terminal 1, depuis le dossier `agent` (reste ouvert) :

    Remove-Item Env:GOOGLE_GENAI_USE_VERTEXAI -ErrorAction SilentlyContinue
    $env:GCP_PROJECT_ID = "green-compute-capstone"
    adk api_server --port 8001 --allow_origins http://127.0.0.1:5500

Terminal 2, depuis la racine (reste ouvert) :

    python -m http.server 5500 --bind 127.0.0.1

Ouvrir ensuite http://127.0.0.1:5500/index.html (pas `localhost`). La clé Google AI Studio reste dans `agent\green_compute_agent\.env`, ignoré par Git.

Exemple : question de latence posée dans la page (la réponse est correcte, mais le texte est rédigé par le modèle).

![Page de démo de l'agent](docs/page_agent.png)

## Coûts et nettoyage

Chaque requête dbt est plafonnée à 1 Go facturé (`maximum_bytes_billed` dans `profiles.yml`). Le volume est de 840 lignes rechargées à chaque exécution, plus un CSV par exécution.

Pour tout arrêter et supprimer (**irréversible**, à lancer seulement en fin de projet, depuis la racine) :

    docker compose -f transformation\docker-compose.yml down
    bq rm -r -f -d green-compute-capstone:landing
    bq rm -r -f -d green-compute-capstone:curated
    bq rm -r -f -d green-compute-capstone:snapshots
    bq rm -r -f -d green-compute-capstone:marts
    gcloud storage rm --recursive gs://green-compute-capstone-green-landing-raw

## Limites

- **Attributs des sites** (capacité, latence, PUE nominal, seuil thermique, stress hydrique) : hypothèses de modélisation. Les latences sont des valeurs de référence.
- **Tarifs du kWh** : scénario fictif versionné. Le changement de tarif de Paris est provoqué pour la démonstration du SCD2. Les GPU disponibles sont simulés.
- **Prévisions Open-Meteo** : ce sont des prévisions, pas des mesures. Les conditions d'usage non commercial sont à relire avant tout autre usage.
- **Carbone** : moyennes annuelles en cycle de vie (Ember 2026 via Our World in Data, données 2025), sans variation horaire. D'autres définitions donnent d'autres valeurs (les émissions directes de RTE sont plus basses). Le scénario B (30 g/kWh) est une **hypothèse**. Le résultat CO2 dépend du scénario : analyse de sensibilité, pas prédiction.
- **`renewable_potential_score`** = solaire / 1000 x 60 + vent / 60 x 40, plafonné à 100 : choix de modélisation, pas une formule du cahier des charges.
- **Unités des colonnes** : `effective_kwh_cost_eur` et `effective_carbon_*_g_per_kwh` sont par kWh informatique (PUE inclus, sans le 0,7) ; les mesures par GPU-heure sont les colonnes `*_per_gpu_hour`. De plus, `effective_carbon_a` utilise un COALESCE vers le scénario B si A est NULL (rattrapage silencieux).
- **Fenêtres Q2 et Q3** : les "48 prochaines heures" sont les 48 premières heures de la prévision chargée. Q3 ne tient compte ni des GPU disponibles ni de la latence.
- **Versions** : l'image Docker utilise `python-dotenv >= 1.2` (exigé par dbt 1.13.0b1), plus récent que `requirements.txt` (1.0.1). dbt 1.13.0b1 est une préversion bêta.
- **Airflow** tourne en local dans Docker, seulement quand la machine est allumée. L'authentification par défaut (Simple auth manager) est prévue pour le développement.
- **Agent Google ADK** : il utilise le modèle `gemini-3.1-flash-lite` avec une clé Google AI Studio (niveau sans frais). Les essais d'accès à Gemini par Vertex AI sur ce projet ont renvoyé des erreurs 403. Le modèle rédige la réponse à partir des outils : seuls les coûts et le CO2 ont été comparés aux sorties directes des outils.

## Captures (dossier `docs/`)

**Source carbone** : intensité carbone de l'électricité (cycle de vie), Ember (2026) via Our World in Data, pour la France et le Maroc, et onglet Sources.

![Our World in Data, France](docs/sources_carbone_france.jpeg)

![Our World in Data, Maroc](docs/sources_carbone_maroc.jpeg)

![Our World in Data, onglet Sources](docs/sources_carbone_onglet_sources.png)

**SCD2** : le tarif de Paris (`par-01`) passe de 0,145 à 0,168 EUR/kWh, changement provoqué pour la démonstration.

![SCD2 avant et après](docs/scd2_avant_apres.png)

**Airflow** : deux exécutions de `green_compute_pipeline` réussies de suite.

![DAG vert deux fois](docs/dag_vert_deux_fois.png)

**Idempotence** : le dossier `forecast/` contient 6 CSV (un par exécution) et `landing.site_hourly_forecast` reste à 840 lignes, car la table est rechargée en entier (`WRITE_TRUNCATE`).

![Idempotence](docs/idempotence.png)

**Tests dbt** : `dbt build` final, 31 éléments réussis (modèles, snapshot, tests).

![dbt build PASS=31](docs/dbt_build_pass31.png)

**Agent ADK** : l'agent Google ADK appelle l'outil `get_site_recommendations` pour 64 GPU pendant 48 h (interface `adk web`).

![Agent ADK](docs/agent_reponse.png)

