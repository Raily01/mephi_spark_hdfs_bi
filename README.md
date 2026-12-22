# финальный проект citybikes

я собрала данные о сетях велопроката и их станциях в одну витрину, чтобы сравнить города и сети по количеству станций и посмотреть, где есть велосипеды и как за них можно платить

у меня не было доступа к учебному airflow и отдельной базе postgresql для этого проекта, поэтому я развернула их у себя через docker compose

metabase я тоже развернула локально, поэтому ниже приложила скрины дашборда из интерфейса

## как я сделала проект

1) сначала я подняла airflow, postgresql, hdfs, clickhouse и metabase через [compose.yaml](compose.yaml)
2) в [Dockerfile](Dockerfile) я настроила образ airflow с java, pyspark и драйвером для postgresql, а в [hadoop/Dockerfile](hadoop/Dockerfile) собрала образ для hdfs
3) в [dags/citybikes.py](dags/citybikes.py) я задала порядок трёх задач, а код загрузки и обработки вынесла в [pipeline.py](pipeline.py)
4) в задаче `load_postgres` я взяла json из папки [data](data) и сохранила сети и станции в таблицы `raily_networks` и `raily_stations`, которые связала по `network_id`
5) в задаче `build_mart` я объединила таблицы в spark, разобрала вложенные поля, привела даты к utc и записала витрину в parquet по пути `hdfs://hdfs:8020/raily/dm`
6) в задаче `load_clickhouse` я прочитала parquet из hdfs и загрузила витрину в таблицу `citybikes.bike_stations`
7) через [dashboard.py](dashboard.py) я подключила clickhouse к metabase и собрала дашборд из шести карточек

## hdfs и clickhouse

я подняла hdfs и clickhouse локально через [compose.yaml](compose.yaml), каждый в своём контейнере

- **hdfs** я использовала как хранилище для файлов витрины, spark записывает туда parquet в каталог `/raily/dm`, а настройки hdfs лежат в папке [hadoop](hadoop)
- **clickhouse** я использовала как базу для запросов дашборда, задача `load_clickhouse` читает parquet из hdfs и загружает данные в `citybikes.bike_stations`, откуда их берёт metabase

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

понадобятся git и запущенный docker с командой `docker compose`

скачать репозиторий и перейти в его папку

```bash
git clone https://github.com/Raily01/mephi_spark_hdfs_bi.git
cd mephi_spark_hdfs_bi
```

поднять сервисы и дождаться готовности, при первом запуске сборка может занять несколько минут

```bash
docker compose up --build -d --wait
```

выполнить все три задачи и создать дашборд

```bash
docker compose exec airflow airflow dags test citybikes
docker compose exec airflow python /opt/airflow/project/dashboard.py
```

открыть [dag citybikes](http://127.0.0.1:8086/dags/citybikes/grid), войти как `admin` и посмотреть результат запуска

посмотреть пароль локального airflow

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

открыть адрес дашборда из вывода `dashboard.py` и войти в metabase, используя `citybikes@example.com` и `CityBikes-local-2026`

после работы остановить сервисы командой `docker compose stop`

## что получилось

я загрузила 781 сеть и 56 738 уникальных станций

для 45,3% сетей в исходных файлах не было списка станций, поэтому я оставила эти сети в витрине и вывела их долю отдельно

больше всего станций в снимке у hello cycling tokyo, всего 3 163

## скрины

в airflow видно, что все три задачи завершились успешно

![запуск dag citybikes](docs/screenshots/airflow.png)

на дашборде metabase видно число сетей и станций, долю сетей без данных о станциях и другие показатели

![дашборд citybikes](docs/screenshots/metabase.png)

отдельно можно посмотреть [график по сетям](docs/screenshots/metabase-networks.png), [график по городам](docs/screenshots/metabase-cities.png) и [таблицу по велосипедам и способам оплаты](docs/screenshots/metabase-bikes.png)

## данные

я использовала файлы курса [networks.json](https://disk.yandex.ru/d/uUs-x3NrkgQixg) и [stations_output](https://disk.yandex.ru/d/ON1QuYSYOwP_Xg)

показатели на дашборде относятся к этому снимку данных
