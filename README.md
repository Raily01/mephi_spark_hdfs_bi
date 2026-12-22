# финальный проект citybikes

я взяла данные citybikes и сделала дашборд, на котором можно сравнить города и сети по числу станций и посмотреть, сколько велосипедов свободно и где принимают оплату картой или телефоном

доступа к учебным airflow, postgresql и metabase у меня не было, поэтому я подняла их у себя через docker compose, вместе с hdfs для хранения parquet и clickhouse для дашборда

## как я сделала проект

1) сначала я подняла airflow, postgresql, hdfs, clickhouse и metabase через [compose.yaml](compose.yaml)
2) образ airflow я собрала из [Dockerfile](Dockerfile), туда добавила java, pyspark и драйвер для postgresql, dockerfile и настройки hdfs лежат в папке [hadoop](hadoop), для clickhouse я взяла готовый образ
3) в [dags/citybikes.py](dags/citybikes.py) я указала, в каком порядке запускать задачи, сами задачи написала в [pipeline.py](pipeline.py)
4) в задаче `load_postgres` я взяла json из папки [data](data) и сохранила сети и станции в таблицы `raily_networks` и `raily_stations`, которые связала по `network_id`
5) в задаче `build_mart` я объединила таблицы в spark, разобрала вложенные поля, привела даты к utc и записала витрину в parquet по пути `hdfs://hdfs:8020/raily/dm`
6) в задаче `load_clickhouse` я прочитала parquet из hdfs и загрузила витрину в таблицу `citybikes.bike_stations`
7) через [dashboard.py](dashboard.py) я подключила clickhouse к metabase и собрала дашборд из шести карточек

## архитектура

```mermaid
flowchart LR
    a["json citybikes"] --> b["postgresql"]
    b --> c["spark"]
    c --> d["hdfs / parquet"]
    d --> e["clickhouse"]
    e --> f["metabase"]
```

порядок задач в airflow

```mermaid
flowchart LR
    a["load_postgres"] --> b["build_mart"] --> c["load_clickhouse"]
```

## стек

python, airflow, docker compose, postgresql, spark, hadoop hdfs, clickhouse, metabase и git

## как запустить у себя

понадобятся git и docker compose

скачать репозиторий и перейти в его папку

```bash
git clone https://github.com/Raily01/mephi_spark_hdfs_bi.git
cd mephi_spark_hdfs_bi
```

поднять пять сервисов из [compose.yaml](compose.yaml), при первом запуске подождать, пока соберутся образы

```bash
docker compose up --build -d --wait
```

запустить dag, чтобы сохранить витрину в hdfs и загрузить её в clickhouse, затем создать дашборд в metabase

```bash
docker compose exec airflow airflow dags test citybikes
docker compose exec airflow python /opt/airflow/project/dashboard.py
```

посмотреть пароль локального airflow

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

открыть [dag citybikes](http://127.0.0.1:8086/dags/citybikes/grid), войти как `admin` и посмотреть результат запуска

открыть ссылку на дашборд, которую выведет `dashboard.py` и войти в metabase с логином `citybikes@example.com` и паролем `CityBikes-local-2026`

после работы остановить сервисы командой `docker compose stop`

## что получилось

я загрузила 781 сеть и 56 738 уникальных станций

у 45,3% сетей в файлах курса не было списка станций, я оставила эти сети в витрине и показала их долю на дашборде

в этих данных больше всего станций у hello cycling tokyo, 3 163

## скрины

в airflow видно, что все три задачи завершились успешно

![запуск dag citybikes](docs/screenshots/airflow.png)

дашборд в metabase

![дашборд citybikes](docs/screenshots/metabase.png)

отдельно можно посмотреть [график по сетям](docs/screenshots/metabase-networks.png), [график по городам](docs/screenshots/metabase-cities.png) и [таблицу по велосипедам и способам оплаты](docs/screenshots/metabase-bikes.png)

## данные

я использовала файлы курса [networks.json](https://disk.yandex.ru/d/uUs-x3NrkgQixg) и [stations_output](https://disk.yandex.ru/d/ON1QuYSYOwP_Xg)
