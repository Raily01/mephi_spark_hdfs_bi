import hashlib
import json
import logging
import os
import re
from itertools import islice
from pathlib import Path

import clickhouse_connect
import psycopg2
from psycopg2.extras import Json, execute_values
from pyspark.sql import SparkSession, functions as F, types as T

PREFIX = os.environ.get("CITYBIKES_PREFIX", "raily")
if not re.fullmatch(r"[a-z][a-z0-9_]{0,40}", PREFIX):
    raise ValueError("CITYBIKES_PREFIX: используйте строчные латинские буквы и цифры")

NETWORKS = f"{PREFIX}_networks"
STATIONS = f"{PREFIX}_stations"
MART = f"hdfs://hdfs:8020/{PREFIX}/dm"
DATA = Path("/opt/airflow/data")
LOG = logging.getLogger(__name__)


def load_postgres():
    networks = json.loads((DATA / "networks.json").read_text())["networks"]
    network_rows = [
        (r["id"], r["name"], Json(r["location"]), r["href"], r["company"],
         r.get("gbfs_href"), r.get("system"), r.get("source"), r.get("ebikes"),
         Json(r["license"]) if "license" in r else None, r.get("scooters"),
         Json(r["instances"]) if "instances" in r else None)
        for r in networks
    ]
    station_rows = []
    for path in sorted((DATA / "stations_output").glob("stations_*.json")):
        network_id = path.stem.removeprefix("stations_")
        for station in json.loads(path.read_text())["stations"]:
            extra = station["extra"]
            key = [extra.get("uid"), station["name"], station["latitude"], station["longitude"]]
            station_id = hashlib.sha256(json.dumps(key).encode()).hexdigest()
            station_rows.append((
                network_id, station_id, station["name"], station["latitude"],
                station["longitude"], station["timestamp"], station.get("bikes"),
                station.get("free"), Json(extra),
            ))

    conn = psycopg2.connect(host="postgres", dbname="citybikes", user="citybikes", password="citybikes")
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {NETWORKS} (
                    id text PRIMARY KEY, name text, location jsonb, href text, company text[],
                    gbfs_href text, system text, source text, ebikes boolean, license jsonb,
                    scooters boolean, instances jsonb
                );
                CREATE TABLE IF NOT EXISTS {STATIONS} (
                    network_id text REFERENCES {NETWORKS}(id), station_id text,
                    name text, latitude double precision, longitude double precision, timestamp text,
                    free_bikes int, empty_slots int, extra jsonb,
                    PRIMARY KEY (network_id, station_id)
                );
                TRUNCATE {STATIONS}, {NETWORKS};
            """)
            execute_values(cur, f"INSERT INTO {NETWORKS} VALUES %s", network_rows)
            execute_values(cur, f"INSERT INTO {STATIONS} VALUES %s ON CONFLICT DO NOTHING", station_rows)
            cur.execute(f"SELECT count(*) FROM {STATIONS}")
            station_count = cur.fetchone()[0]
    finally:
        conn.close()
    LOG.info("в postgres загружено сетей: %s, станций: %s", len(network_rows), station_count)


def spark_session(name):
    return (
        SparkSession.builder.appName(name).master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars", "/opt/postgresql.jar")
        .getOrCreate()
    )


def postgres_table(spark, query):
    return spark.read.jdbc(
        "jdbc:postgresql://postgres:5432/citybikes", f"({query}) AS source",
        properties={"user": "citybikes", "password": "citybikes", "driver": "org.postgresql.Driver"},
    )


def parse_time(column):
    value = F.trim(column)
    number = F.when(value.rlike(r"^[0-9]{10,13}$"), value.cast("long"))
    return (
        F.when(number.between(1000000000, 9999999999), F.timestamp_seconds(number))
        .when(number.between(1000000000000, 9999999999999), F.timestamp_millis(number))
        .when(~value.rlike(r"^[0-9]+$"), F.try_to_timestamp(value))
    )


def build_mart():
    spark = spark_session("citybikes hdfs")
    try:
        networks = postgres_table(spark, f"SELECT id, name, location::text, company, system FROM {NETWORKS}")
        stations = postgres_table(spark, f"""
            SELECT network_id, station_id, name, latitude, longitude, timestamp,
                   free_bikes, empty_slots, extra::text FROM {STATIONS}
        """)
        location_schema = T.StructType([
            T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
            T.StructField("city", T.StringType()), T.StructField("country", T.StringType()),
        ])
        extra_schema = T.StructType([
            T.StructField("renting", T.StringType()), T.StructField("returning", T.StringType()),
            T.StructField("last_updated", T.StringType()), T.StructField("slots", T.IntegerType()),
            T.StructField("ebikes", T.IntegerType()), T.StructField("has_ebikes", T.BooleanType()),
            T.StructField("payment", T.ArrayType(T.StringType())),
            T.StructField("payment-terminal", T.BooleanType()),
            T.StructField("address", T.StringType()), T.StructField("post_code", T.StringType()),
        ])
        networks = networks.withColumn("location", F.from_json("location", location_schema)).alias("n")
        stations = stations.withColumn("extra", F.from_json("extra", extra_schema)).alias("s")
        # сохраняю сети без станций
        joined = networks.join(stations, F.col("n.id") == F.col("s.network_id"), "left")
        mart = joined.select(
            F.col("n.id").alias("network_id"), F.trim("n.name").alias("network_name"),
            F.col("n.location.latitude").alias("network_latitude"),
            F.col("n.location.longitude").alias("network_longitude"),
            F.trim("n.location.city").alias("city"), F.trim("n.location.country").alias("country"),
            F.transform("n.company", lambda company: F.trim(company)).alias("company"),
            F.size("n.company").alias("companies_count"), F.trim("n.system").alias("system"),
            F.col("s.station_id"), F.trim("s.name").alias("station_name"),
            F.col("s.latitude").alias("station_latitude"), F.col("s.longitude").alias("station_longitude"),
            parse_time(F.col("s.timestamp")).alias("station_timestamp"), "free_bikes", "empty_slots",
            F.col("s.extra.renting").cast("boolean").alias("renting"),
            F.col("s.extra.returning").cast("boolean").alias("returning"),
            parse_time(F.col("s.extra.last_updated")).alias("last_updated"),
            F.col("s.extra.slots").alias("slots"), F.col("s.extra.ebikes").alias("ebikes"),
            F.col("s.extra.has_ebikes").alias("has_ebikes"),
            F.transform("s.extra.payment", lambda method: F.trim(method)).alias("payment"),
            F.col("s.extra.`payment-terminal`").alias("payment_terminal"),
            F.trim("s.extra.address").alias("address"), F.trim("s.extra.post_code").alias("post_code"),
            F.concat(F.trim("n.name"), F.lit("/"), F.trim("s.name")).alias("network_station"),
        )
        mart.write.mode("overwrite").parquet(MART)
        LOG.info("витрина сохранена в %s", MART)
    finally:
        spark.stop()


def load_clickhouse():
    spark = spark_session("citybikes clickhouse")
    client = clickhouse_connect.get_client(
        host="clickhouse", database="citybikes", username="citybikes", password="citybikes"
    )
    try:
        frame = spark.read.parquet(MART)
        client.command("""
            CREATE TABLE IF NOT EXISTS bike_stations (
                network_id String, network_name String,
                network_latitude Nullable(Float64), network_longitude Nullable(Float64),
                city Nullable(String), country Nullable(String), company Array(String),
                companies_count Int32, system Nullable(String), station_id Nullable(String),
                station_name Nullable(String), station_latitude Nullable(Float64),
                station_longitude Nullable(Float64), station_timestamp Nullable(DateTime('UTC')),
                free_bikes Nullable(Int32), empty_slots Nullable(Int32), renting Nullable(Bool),
                returning Nullable(Bool), last_updated Nullable(DateTime('UTC')), slots Nullable(Int32),
                ebikes Nullable(Int32), has_ebikes Nullable(Bool), payment Array(String),
                payment_terminal Nullable(Bool), address Nullable(String), post_code Nullable(String),
                network_station Nullable(String)
            ) ENGINE = MergeTree ORDER BY network_id
        """)
        client.command("CREATE TABLE IF NOT EXISTS bike_stations_next AS bike_stations")
        client.command("TRUNCATE TABLE bike_stations_next")
        frame = frame.withColumn("payment", F.coalesce("payment", F.array().cast("array<string>")))
        rows = frame.toLocalIterator()
        count = 0
        while batch := list(islice(rows, 5000)):
            client.insert("bike_stations_next", [tuple(row) for row in batch], column_names=frame.columns)
            count += len(batch)
        client.command("EXCHANGE TABLES bike_stations AND bike_stations_next")
        client.command("DROP TABLE bike_stations_next")
        LOG.info("в clickhouse загружено строк: %s", count)
    finally:
        client.close()
        spark.stop()
