import os
import signal
import sys
import threading
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def load_env_file() -> None:
    """Charge les variables d'un fichier .env sans écraser celles déjà définies."""
    script_dir = Path(__file__).resolve().parent
    candidates = [
        script_dir / ".env",
        script_dir.parent / ".env",
        Path(".env"),
    ]
    env_path = next((p for p in candidates if p.is_file()), None)
    if not env_path:
        return

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


load_env_file()

# Répertoire des fichiers JSON
OUTPUT_JSON_DIR = Path(os.getenv("OUTPUT_JSON_DIR", "./output/kpis_json")).resolve()
OUTPUT_JSON_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_JSON_COALESCE = int(os.getenv("OUTPUT_JSON_COALESCE", "1"))

# Côté hôte : adaptez ces valeurs dans votre .env (ex. localhost:9092 ou localhost:29092)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "client_tickets")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DB = os.getenv("MYSQL_DATABASE", "indutech_poc")
MYSQL_USER = os.getenv("MYSQL_USER", "poc_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")

if not MYSQL_PASSWORD:
    raise RuntimeError(
        "MYSQL_PASSWORD est vide : vérifiez votre fichier .env ou vos variables d'environnement."
    )

CHECKPOINT_BASE = Path(os.getenv("SPARK_CHECKPOINT_DIR", "./checkpoints")).resolve()
CHECKPOINT_BASE.mkdir(parents=True, exist_ok=True)

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
    "?createDatabaseIfNotExist=true&useSSL=false&allowPublicKeyRetrieval=true"
)

# En local hors conteneur : on laisse Spark gérer les packages/jars via spark.jars.packages
packages = os.getenv(
    "SPARK_PACKAGES",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,com.mysql:mysql-connector-j:8.4.0",
)

spark = (
    SparkSession.builder
    .master(os.getenv("SPARK_MASTER", "local[*]"))
    .appName("ClientTicketsStreamingAnalyticsLocal")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.packages", packages)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

ticket_schema = StructType([
    StructField("ticket_id", StringType(), True),
    StructField("client_id", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("demande", StringType(), True),
    StructField("type_demande", StringType(), True),
    StructField("priorite", StringType(), True),
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
    .load()
)

enriched_tickets = (
    raw_stream
    .select(
        F.from_json(F.col("value").cast("string"), ticket_schema).alias("data"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    .select("data.*", "kafka_timestamp")
    .filter(F.col("ticket_id").isNotNull())
    .withColumn("event_time", F.coalesce(F.to_timestamp(F.col("created_at")), F.col("kafka_timestamp")))
    .withColumn(
        "equipe_assignee",
        F.when(F.col("type_demande") == "Facturation", F.lit("Équipe Facturation & Paiements"))
         .when(F.col("type_demande") == "Technique", F.lit("Équipe Support Technique N2"))
         .when(F.col("type_demande") == "Compte", F.lit("Équipe Identité & Comptes"))
         .when(F.col("type_demande") == "Commercial", F.lit("Équipe Sales & CSM"))
         .otherwise(F.lit("Équipe Triage Général")),
    )
    .withColumn(
        "sla_heures",
        F.when(F.col("priorite") == "urgente", F.lit(2))
         .when(F.col("priorite") == "haute", F.lit(8))
         .when(F.col("priorite") == "moyenne", F.lit(24))
         .otherwise(F.lit(72)),
    )
    .withColumn("est_critique", F.col("priorite").isin(["haute", "urgente"]))
)

kpis_tickets = (
    enriched_tickets
    .withWatermark("event_time", "5 minutes")
    .groupBy(
        F.window(F.col("event_time"), "1 minute").alias("fenetre_1m"),
        F.col("type_demande"),
        F.col("equipe_assignee"),
        F.col("priorite"),
    )
    .agg(
        F.count("ticket_id").alias("nb_tickets"),
        F.approx_count_distinct("client_id").alias("nb_clients_distincts"),
        F.min("sla_heures").alias("sla_min_heures"),
    )
    .select(
        F.col("fenetre_1m.start").alias("fenetre_debut"),
        F.col("fenetre_1m.end").alias("fenetre_fin"),
        "type_demande",
        "equipe_assignee",
        "priorite",
        "nb_tickets",
        "nb_clients_distincts",
        "sla_min_heures",
    )
)


def write_kpis_to_mysql(batch_df, batch_id: int) -> None:
    """Écrit chaque micro-batch non vide dans la table MySQL ticket_kpis_1m."""
    if batch_df.isEmpty():
        return
    (
        batch_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "ticket_kpis_1m")
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .mode("append")
        .save()
    )


def export_kpis_json_by_date(spark_session: SparkSession) -> None:
    """Exporte les KPI consolidés depuis MySQL en JSON partitionné par date."""
    OUTPUT_JSON_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Export final des KPI vers JSON ({OUTPUT_JSON_DIR})...")

    try:
        kpis_df = (
            spark_session.read
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", "ticket_kpis_1m")
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASSWORD)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .load()
        )
    except Exception as exc:
        print(f"Impossible de lire la table MySQL ticket_kpis_1m : {exc}")
        return

    if kpis_df.rdd.isEmpty():
        print("Aucun KPI trouvé dans MySQL, export JSON ignoré.")
        return

    json_df = (
        kpis_df
        .withColumn("date", F.date_format(F.col("fenetre_debut"), "yyyy-MM-dd"))
        .withColumn("fenetre_debut", F.date_format(F.col("fenetre_debut"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .withColumn("fenetre_fin", F.date_format(F.col("fenetre_fin"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
    )

    if OUTPUT_JSON_COALESCE > 0:
        json_df = json_df.coalesce(OUTPUT_JSON_COALESCE)

    (
        json_df.write
        .mode("overwrite")
        .partitionBy("date")
        .option("compression", "none")
        .json(str(OUTPUT_JSON_DIR))
    )
    print(f"Export JSON terminé avec succès dans : {OUTPUT_JSON_DIR}")


# Démarrage des flux de streaming
console_query = (
    kpis_tickets.writeStream
    .queryName("console_kpis")
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", str(CHECKPOINT_BASE / "console_kpis"))
    .start()
)

mysql_query = (
    kpis_tickets.writeStream
    .queryName("mysql_kpis")
    .outputMode("update")
    .foreachBatch(write_kpis_to_mysql)
    .option("checkpointLocation", str(CHECKPOINT_BASE / "mysql_kpis"))
    .start()
)

# Gestion propre de l'arrêt (Ctrl+C ou touche 'q' + Entrée)
stop_event = threading.Event()


def trigger_stop(reason: str) -> None:
    if not stop_event.is_set():
        print(f"\nArrêt demandé ({reason}). Fermeture propre des flux...")
        stop_event.set()


def listen_for_quit_key() -> None:
    """Permet d'arrêter proprement le script en tapant 'q' puis Entrée."""
    while not stop_event.is_set():
        try:
            line = sys.stdin.readline()
            if not line:
                break
            if line.strip().lower() == "q":
                trigger_stop("touche 'q'")
                break
        except Exception:
            break


def stop_all_streams(spark_session: SparkSession) -> None:
    for query in spark_session.streams.active:
        try:
            query.stop()
        except Exception:
            pass


signal.signal(signal.SIGINT, lambda signum, frame: trigger_stop("Ctrl+C"))
signal.signal(signal.SIGTERM, lambda signum, frame: trigger_stop("SIGTERM"))

if sys.stdin and sys.stdin.isatty():
    threading.Thread(target=listen_for_quit_key, daemon=True).start()

print("Streaming démarré. Appuyez sur Ctrl+C ou tapez 'q' puis Entrée pour arrêter proprement et exporter en JSON.")

try:
    while not stop_event.is_set():
        if spark.streams.active:
            spark.streams.awaitAnyTermination(1)
        else:
            stop_event.wait(1)
except KeyboardInterrupt:
    trigger_stop("Ctrl+C")
finally:
    stop_all_streams(spark)
    export_kpis_json_by_date(spark)
    try:
        spark.stop()
    except Exception:
        pass
    print("\n✅ Tout a été fait : flux arrêtés, export JSON terminé et Spark fermé proprement.")