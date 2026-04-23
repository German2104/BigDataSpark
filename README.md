# BigDataSpark

Лабораторная работа №2 по ETL на Apache Spark.

В репозитории реализован минимально достаточный пайплайн под требования лабораторной:

- исходные CSV автоматически загружаются в PostgreSQL в `staging.mock_data`
- Spark-джоба строит звезду в PostgreSQL (`dwh.dim_*`, `dwh.fact_sales`)
- Spark-джоба строит 6 витрин в ClickHouse (`reports.*`)
- инфраструктура поднимается через `docker-compose`

## Что сделано

### 1. Источник данных

Исходные файлы лежат в каталоге [исходные данные](</Users/german3111/Documents/BigDataSpark/исходные данные>).

При старте контейнера PostgreSQL:

- создаются схемы `staging` и `dwh`
- создаётся таблица `staging.mock_data`
- все 10 CSV загружаются в staging через `\copy`

### 2. Модель данных

Используется модель звезда:

- `dwh.dim_customers`
- `dwh.dim_sellers`
- `dwh.dim_suppliers`
- `dwh.dim_products`
- `dwh.dim_stores`
- `dwh.dim_dates`
- `dwh.fact_sales`

### 3. Витрины в ClickHouse

Создаются 6 отдельных таблиц:

- `reports.product_sales_report`
- `reports.customer_sales_report`
- `reports.time_sales_report`
- `reports.store_sales_report`
- `reports.supplier_sales_report`
- `reports.product_quality_report`

## Важные допущения

В исходных данных поля `sale_customer_id`, `sale_seller_id` и `sale_product_id` повторяются между файлами и не являются глобально уникальными. Поэтому в ETL используются устойчивые натуральные ключи:

- клиент: `customer_email`
- продавец: `seller_email`
- поставщик: `supplier_email`
- продукт: составной ключ из характеристик продукта и `supplier_email`
- магазин: набор полей магазина с опорой на `store_email`

Поле `id` из CSV сохраняется в факте как `source_row_id`, а суррогатный ключ факта создаётся отдельно.

## Структура проекта

```text
.
├── clickhouse
│   └── init
├── docker-compose.yml
├── postgres
│   └── init
├── spark
│   └── jobs
└── исходные данные
```

## Как запускать

### 1. Поднять окружение

```bash
docker compose up -d
```

После запуска будут доступны:

- PostgreSQL: `localhost:55432`
- ClickHouse HTTP: `localhost:8123`
- ClickHouse native: `localhost:9000`
- Spark Master UI: `http://localhost:8080`
- Spark Worker UI: `http://localhost:8081`

### 2. Запустить ETL в звезду

```bash
docker exec -it bigdata-spark-master spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.3 \
  /opt/project/spark/jobs/etl_to_star.py
```

### 3. Построить витрины в ClickHouse

```bash
docker exec -it bigdata-spark-master env CLICKHOUSE_USER=spark spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.3,com.clickhouse:clickhouse-jdbc:0.6.3 \
  /opt/project/spark/jobs/etl_to_clickhouse.py
```

## Как проверять

### PostgreSQL

Проверка staging:

```sql
SELECT COUNT(*) FROM staging.mock_data;
```

Проверка звезды:

```sql
SELECT COUNT(*) FROM dwh.fact_sales;
SELECT COUNT(*) FROM dwh.dim_customers;
SELECT COUNT(*) FROM dwh.dim_products;
```

### ClickHouse

Проверка витрин:

```sql
SELECT COUNT(*) FROM reports.product_sales_report;
SELECT * FROM reports.product_sales_report WHERE is_top_10 = 1 ORDER BY sales_rank;

SELECT COUNT(*) FROM reports.customer_sales_report;
SELECT * FROM reports.customer_sales_report WHERE is_top_10 = 1 ORDER BY customer_rank;

SELECT * FROM reports.time_sales_report ORDER BY year, month;

SELECT * FROM reports.store_sales_report WHERE is_top_5 = 1 ORDER BY store_rank;

SELECT * FROM reports.supplier_sales_report WHERE is_top_5 = 1 ORDER BY supplier_rank;

SELECT * FROM reports.product_quality_report ORDER BY best_rating_rank LIMIT 10;
```

## Что лежит в Spark-джобах

### `spark/jobs/etl_to_star.py`

Джоба:

- читает `staging.mock_data` через JDBC
- парсит даты продаж и продукта
- строит измерения с суррогатными ключами
- собирает `dwh.fact_sales`
- выгружает результат обратно в PostgreSQL

### `spark/jobs/etl_to_clickhouse.py`

Джоба:

- читает факт и измерения из PostgreSQL
- считает агрегаты по продуктам, клиентам, времени, магазинам, поставщикам и качеству
- создаёт 6 таблиц в ClickHouse через JDBC

## Что не включено

Опциональные реализации для Cassandra, Neo4j, MongoDB и Valkey в этой версии не делались, потому что в условии они обозначены как бонусные.
