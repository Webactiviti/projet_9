# Modélisez une infrastructure dans le cloud


## 🚀 Prérequis

Avant de commencer, assure-toi d'avoir installé sur ta machine :
* [Docker Engine](https://docs.docker.com/get-docker/) et **Docker Compose V2**
* [Git](https://git-scm.com/)

---

## 🛠️ Installation et Lancement 

### 1. Cloner le dépôt
```bash
git clone [https://github.com/webactiviti/projet_9.git](https://github.com/Webactiviti/projet_9.git)
cd projet_9
```


## ⚙️ Configuration des variables d'environnement (`.env`)

Pour des raisons de sécurité, les identifiants de connexion et mots de passe ne sont pas inclus en dur dans le code source ni versionnés sur GitHub. 

Après avoir cloné le projet, vous devez **créer un fichier `.env` à la racine du projet**.

###  Création du fichier `.env`

Exécutez la commande suivante dans votre terminal à la racine du projet :

```bash
cp .env.example .env

```



# 1. Etape création REDPANDA
### Redpanda (Broker de streaming compatible Kafka) Construction de l'image personnalisée et démarrage du conteneur sur le réseau 'data-net' (ports 9092 pour Kafka et 9644 pour l'API Admin/métriques).

docker build -t mon-redpanda ./redpanda
docker run -d --name redpanda --network data-net -p 9092:9092 -p 9644:9644 mon-redpanda


### Redpanda Console (Interface web de supervision du cluster) Démarrage de l'interface graphique connectée au broker Redpanda sur le port 8080.

docker run -d \
  --name redpanda-console \
  --network data-net \
  -p 8080:8080 \
  -e KAFKA_BROKERS=redpanda:29092 \
  docker.redpanda.com/redpandadata/console:v3.15.0

# 2. Etape création BDD MYSQL
### MySQL (Base de données relationnelle) Construction de l'image et lancement du serveur avec variables d'environnement, exposition du port 3306 .

docker build -t mon-mysql ./mysql
docker run -d --name mysql --network data-net --env-file .env -p 3306:3306 -v mysql_data:/var/lib/mysql mon-mysql


### phpMyAdmin (Interface web d'administration MySQL). Démarrage de phpMyAdmin sur le port 8082, relié au conteneur MySQL.

docker run -d \
  --name pma \
  --network data-net \
  -p 8082:80 \
  -e PMA_HOST=mysql \
  -e PMA_PORT=3306 \
  phpmyadmin/phpmyadmin


# 3. Etape création SPARK
### Apache Spark (Moteur de traitement de données). Construction de l'image et démarrage du conteneur Spark (ports 8081 pour l'UI Master et 4040 pour l'UI d'exécution/application).

docker build -t mon-spark ./spark
docker run -d --name spark --network data-net -p 8081:8080 -p 4040:4040 mon-spark


### Démarrage du Spark Master. Lancement en arrière-plan du processus Master Spark à l'intérieur du conteneur.

docker exec -d spark /opt/spark/sbin/start-master.sh

# 4. Etape mise en service gestion tickets et génération


## Lancement de gestion de tickets par spark
uv run spark_tickets.py

## Lancement du générateur de tickets

uv run producer_tickets.py 

## Génération des rapports

uv run generate_report.py

## Graphe pipeline 

```mermaid
flowchart LR
    subgraph Sources["Sources de données"]
        Tickets["Flux / Sources de tickets<br/>(Producteurs d'événements)"]
        EnvConfig[".env & spark_tickets.py<br/>(Configuration & logique ETL)"]
    end

    subgraph Réseau["Réseau Docker : data-net"]
        subgraph Ingestion["Extract & Streaming"]
            RP["Redpanda Broker<br/>(Ports 9092, 9644 / Kafka :29092)"]
            RPC["Redpanda Console<br/>(UI :8080)"]
        end

        subgraph Traitement["Transform (ETL)"]
            SP["Apache Spark Master & Job<br/>(spark-submit + spark-sql-kafka)<br/>(UIs :8081, :4040)"]
        end

        subgraph Stockage["Load & Supervision"]
            DB[("MySQL<br/>(Port 3306)<br/>Volume: mysql_data")]
            PMA["phpMyAdmin<br/>(UI :8082)"]
        end
    end

    Tickets -->|"Publication d'événements"| RP
    RP <-->|"KAFKA_BROKERS=redpanda:29092"| RPC
    EnvConfig -.->|"docker cp vers /app/"| SP
    RP -->|"Consommation streaming<br/>(spark-sql-kafka)"| SP
    SP -->|"Écriture des données<br/>transformées (Load)"| DB
    DB <-->|"Administration & requêtes<br/>(PMA_HOST=mysql:3306)"| PMA

```


## 📂 Structure du Répertoire 
```text
projet_9
├── .env                         # Variables d'environnement (brokers, DB, memoire Spark)
├── mysql
│   └── Dockerfile               # Image docker mysql
├── redpanda
│   └── Dockerfile               # Image docker Redpanda
├── spark
│   └── Dockerfile               # Image docker spark
└── output                       # Répertoire de sortie des fichiers Spark en JSON
└── spark_tickets.py             # Gestion tickets avec pySpark
└── producer_tickets.py          # Générateur de tickets
└── README.md                    # Documentation du projet
└── pyproject.toml               # librairies du projet
└── generate_report.py           # Génération des rapport des fichiers JSON présent dans output
```
