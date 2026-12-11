# Conversion pole → victoire en F1 — Pipeline Big Data

Projet ECE Big Data Frameworks (2026). Question : **à quelle fréquence la pole position se transforme-t-elle en victoire, selon chaque ère réglementaire de la Formule 1 ?** On y répond avec une architecture médaillon (Bronze → Silver → Gold) sur stockage objet S3, traitée avec PySpark sur Onyxia, puis on vérifie les données et on compare PySpark à DuckDB.

## Architecture

```
Dump CSV F1 ──► Bronze (CSV brut) ──► Silver (Parquet typé) ──► Gold (KPIs par ère)
                 s3://$S3_BUCKET/       s3://$S3_BUCKET/         s3://$S3_BUCKET/
                 bronze/f1/             silver/f1/               gold/f1_pole_conversion/
                                             │
                                             ├──► 04 vérification (classement 2020)
                                             └──► 05 benchmark (PySpark vs DuckDB)
```

| Étape | Script | Rôle |
|---|---|---|
| Bronze | `01_ingest_bronze.py` | Télécharge `races`, `results`, `drivers`, `qualifying` (CSV) et les dépose tels quels sur S3 (boto3) |
| Silver | `02_transform_silver.py` | Audit qualité (abandons, départs des stands, Q3 manquants, polemen pénalisés), `\N` → null, typage, Parquet |
| Gold | `03_aggregate_gold.py` | Garde les départs en grid = 1, associe chaque saison à une ère, calcule `pole_wins`, `pole_to_win_pct`, `avg_finish_pos` (Parquet + CSV) |
| Contrôle | `04_verify_results.py` | Recalcule le classement pilotes 2020 depuis le Silver et le compare au résultat officiel FIA |
| Bench | `05_benchmark.py` | Exécute la même agrégation Gold avec PySpark et DuckDB sur les Parquet Silver |

Spark tourne en mode `local[*]` dans le service Onyxia et lit S3 (MinIO) via `s3a://` ; DuckDB le lit via son extension `httpfs`.

## Exécution

Sur un service Onyxia **VSCode-PySpark** (ou Jupyter-PySpark), qui injecte les identifiants S3 (`AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`) :

```bash
git clone https://github.com/FelixBERTENBURG/FrameWorkBigDATA.git && cd FrameWorkBigDATA
pip install -r requirements.txt
export S3_BUCKET=user-<identifiant-onyxia>     # votre bucket personnel Onyxia
./src/run_all.sh                                # étapes 01 → 05, arrêt à la première erreur
./src/run_all.sh 04 05                          # ou seulement certaines étapes
BENCH_RUNS=5 python3 src/05_benchmark.py        # benchmark avec plus de runs (3 par défaut)
```

`run_all.sh` refuse de démarrer si `S3_BUCKET` ou les variables AWS sont absentes.

## Résultats

| Ère | Départs en pole | Victoires | Pole → victoire | Pos. moy. à l'arrivée |
|---|---|---|---|---|
| 1950–1982 Classique | 384 | 132 | 34,38 % | 7,13 |
| 1983–1993 Turbo / Active | 175 | 72 | 41,14 % | 6,55 |
| 1994–2008 V10 / V8 / Ravitaillement | 255 | 112 | 43,92 % | 5,43 |
| 2009–2013 KERS / DRS | 94 | 46 | 48,94 % | 3,95 |
| 2014–2021 Hybride V6 | 151 | 79 | 52,32 % | 3,29 |

La pole est devenue de plus en plus décisive : environ 1 victoire sur 3 dans les premières décennies, plus d'1 sur 2 à l'ère hybride. L'ère « effet de sol » (2022+) est prévue dans le code mais reste vide, car notre source s'arrête à la saison 2021.

## Vérification

`04_verify_results.py` additionne les points par pilote pour 2020 à partir de la couche Silver. Il trouve 17 Grands Prix et **Lewis Hamilton = 347 pts avec 11 victoires**, conforme au classement officiel FIA (suivi de Bottas 223 et Verstappen 214). Le script sort avec le code 1 en cas d'écart, ce qui arrête `run_all.sh`.

## Benchmark : PySpark vs DuckDB

Même requête Gold, mêmes fichiers Parquet Silver sur S3, 3 runs chacun (`evidence/04_benchmark.png`) :

| Moteur | Démarrage | Meilleur run | Run moyen |
|---|---|---|---|
| PySpark (`local[*]`) | 12,645 s | 2,607 s | 6,597 s |
| DuckDB (in-process) | 0,213 s | 0,051 s | 0,076 s |

Les deux moteurs donnent des résultats identiques. DuckDB est **~87× plus rapide** en moyenne (hors démarrage). À cette échelle (quelques Mo), le coût de la JVM, de l'ordonnancement des tâches et du shuffle de Spark domine, alors que DuckDB exécute une requête vectorisée dans un seul processus. Spark ne devient rentable que lorsque les données ne tiennent plus sur une machine ou sur un vrai cluster.

## Organisation du dépôt

```
src/        scripts 01–05 du pipeline + run_all.sh
evidence/   01_s3_bronze.png, 02_verification.png, 03_s3_gold.png, 04_benchmark.png
k8s/        réservé aux manifests Kubernetes (vide pour l'instant)
requirements.txt   pyspark, boto3, duckdb
```

## Auteurs

- **Félix Bertenburg** : ingestion (Bronze), nettoyage et audit Silver, agrégation Gold
- **Léo-Pol Bernard-Chaussée** : vérification, benchmark, orchestration (`run_all.sh`), documentation
