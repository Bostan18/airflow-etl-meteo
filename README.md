\# pipeline ETL Airflow — DAG météo Abidjan automatisé



Automatisation de pipelines ETL. Ici, nous avons un pipeline qui se lance de façon manuelle.

Nous allons le faire tourner automatiquement chaque à heure fixe avec Apache Airflow.



\## Architecture

```

Airflow -> Docker -> ETL automatisé

```



\## Stack technique

\- Python 3.12

\- Apache Airflow v2.9.1

\- Docker

\- PostgreSQL v15



\## Fonctionnalités

\- Lancement des pipelines à l'heure prévue

\- Relance automatiquement en cas d'échec

\- Garder un historique de chaque exécution

\- Envoie d'alertes si quelque chose se passe mal



\## Installation

```bash

git clone https://github.com/Bostan18/airflow-etl-meteo.git

cd airflow-etl

py -3.12 -m venv venv

venv\\Scripts\\activate

pip install numpy==2.4.3 pandas==3.0.1 python-dateutil==2.9.0.post0 six==1.17.0 tzdata==2025.3

```



\## Configuration

Crée un fichier `.env` :

```env

```



\## Lancement

```bash

docker compose up -d

docker compose ps

```



NB : pyrightconfig.json --> c'est pour lutter efficement contre les warnings de vscode. ça n'affecte pas le clode.

