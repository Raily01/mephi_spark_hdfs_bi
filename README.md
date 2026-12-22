# Финальный проект CityBikes

Цель проекта — собрать данные о сетях велопроката и станциях в одну витрину, чтобы сравнить сети и города по количеству станций и посмотреть, где доступны велосипеды.

## Архитектура и логика

```mermaid
flowchart LR
    JSON["json citybikes"] --> PG["postgresql<br/>сети и станции"]
    PG --> SP["spark<br/>join и очистка"]
    SP --> HD["hdfs<br/>витрина parquet"]
    HD --> CH["clickhouse<br/>bike_stations"]
    CH --> MB["metabase<br/>дашборд"]
    AF["airflow"] -.-> PG
    AF -.-> SP
    AF -.-> CH
```

Последовательность задач в [DAG CityBikes](dags/citybikes.py):

```mermaid
flowchart LR
    A["load_postgres"] --> B["build_mart"] --> C["load_clickhouse"]
```
- в postgresql я храню исходные данные в таблицах `raily_networks` и `raily_stations`. поле `network_id` связывает станцию с сетью. в исходных json число велосипедов называется `bikes`, а число свободных мест `free`
- spark разбирает вложенные поля, объединяет таблицы и сохраняет parquet в `hdfs://hdfs:8020/raily/dm`. даты храню в utc. сети без станций оставляю в витрине, чтобы оценить покрытие данных
- готовую витрину загружаю в clickhouse через `clickhouse_connect`. metabase читает её из таблицы `citybikes.bike_stations`

## Стек

Python, Apache Airflow, Docker Compose, PostgreSQL, Apache Spark, Hadoop HDFS, ClickHouse, Metabase и Git.

## запуск

```bash
docker compose up --build -d --wait
docker compose exec airflow airflow dags test citybikes
docker compose exec airflow python /opt/airflow/project/dashboard.py
```

первый запуск скачивает образы и может занять несколько минут. для именного префикса таблиц можно задать `CITYBIKES_PREFIX` в `.env` перед запуском. например, `CITYBIKES_PREFIX=i_ivanov`. тот же префикс будет в пути hdfs

dag открывается в [airflow](http://127.0.0.1:8086/dags/citybikes/grid). логин `admin`, пароль выводится командой `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`

скрипт создания дашборда печатает его адрес. [metabase](http://127.0.0.1:3010) открывается с логином `citybikes@example.com` и паролем `CityBikes-local-2026`. это локальная учебная учётная запись

## что получилось

в списке 781 сеть, а в файлах 56 738 уникальных станций. для 45,3% сетей станций в снимке нет. среди сетей со станциями больше всего точек у hello cycling tokyo: 3 163

## данные

использую снимок из задания: [networks.json](https://disk.yandex.ru/d/uUs-x3NrkgQixg) и [stations_output](https://disk.yandex.ru/d/ON1QuYSYOwP_Xg). доля сетей без станций относится к этому снимку. по нему нельзя узнать, сколько велосипедов сейчас в поездке
