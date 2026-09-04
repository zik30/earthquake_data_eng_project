# Earthquake Data Pipeline & Analytics Platform (End-to-End DE Project)

Пайплайн данных полного цикла (End-to-End Data Pipeline) для сбора, обработки, многослойного моделирования и визуализации глобальных сейсмических данных в реальном времени.

Проект демонстрирует проектирование масштабируемой архитектуры корпоративного уровня (Lakehouse / DWH) с упором на отказоустойчивость, идемпотентность и автоматизацию.

---

## 📌 Оглавление

- [Архитектура решения](https://www.google.com/search?q=%23-%D0%B0%D1%80%D1%85%D0%B8%D1%82%D0%B5%D0%BA%D1%82%D1%83%D1%80%D0%B0-%D1%80%D0%B5%D1%88%D0%B5%D0%BD%D0%B8%D1%8F)
- [Технологический стек](https://www.google.com/search?q=%23-%D1%82%D0%B5%D1%85%D0%BD%D0%BE%D0%BB%D0%BE%D0%B3%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B8%D0%B9-%D1%81%D1%82%D0%B5%D0%BA)
- [Слои данных (Data Modeling)](https://www.google.com/search?q=%23-%D1%81%D0%BB%D0%BE%D0%B8-%D0%B4%D0%B0%D0%BD%D0%BD%D1%8B%D1%85-data-modeling)
- [Ключевые инженерные решения](https://www.google.com/search?q=%23-%D0%BA%D0%BB%D1%8E%D1%87%D0%B5%D0%B2%D1%8B%D0%B5-%D0%B8%D0%BD%D0%B6%D0%B5%D0%BD%D0%B5%D1%80%D0%BD%D1%8B%D0%B5-%D1%80%D0%B5%D1%88%D0%B5%D0%BD%D0%B8%D1%8F)
- [Структура репозитория](https://www.google.com/search?q=%23-%D1%81%D1%82%D1%80%D1%83%D0%BA%D1%82%D1%83%D1%80%D0%B0-%D1%80%D0%B5%D0%BF%D0%BE%D0%B7%D0%B8%D1%82%D0%BE%D1%80%D0%B8%D1%8F)
- [Развертывание и быстрый старт](https://www.google.com/search?q=%23-%D1%80%D0%B0%D0%B7%D0%B2%D0%B5%D1%80%D1%82%D1%8B%D0%B2%D0%B0%D0%BD%D0%B8%D0%B5-%D0%B8-%D0%B1%D1%8B%D1%81%D1%82%D1%80%D1%8B%D0%B9-%D1%81%D1%82%D0%B0%D1%80%D1%82)
- [Визуализация (Metabase)](https://www.google.com/search?q=%23-%D0%B2%D0%B8%D0%B7%D1%83%D0%B0%D0%BB%D0%B8%D0%B7%D0%B0%D1%86%D0%B8%D1%8F-metabase)

---

## 🏛 Архитектура решения

Пайплайн реализует классический паттерн **ELT (Extract, Load, Transform)** с поэтапным преобразованием сырых данных в бизнес-метрики:

```text
[ USGS Earthquake API ]
          │
          ▼ (Python + Airflow Task)
   [ MinIO (S3) ]  ───► Layer: Raw (gzipped Parquet)
          │
          ▼ (DuckDB Engine via S3-to-PG transfer)
[ PostgreSQL (ODS) ]  ───► Layer: ODS (fct_earthquake)
          │
          ▼ (Airflow SQLExecuteQueryOperator / Sensors)
[ PostgreSQL (STG -> DM) ]  ───► Layer: DM (fct_avg_day_earthquake, etc.)
          │
          ▼
   [ Metabase ]  ───► BI Dashboards & Geospatial Analytics

```

1. **Ingestion (Raw):** Данные извлекаются из внешнего API (USGS Earthquakes) и архивируются в объектное хранилище **MinIO (S3)** в формате partitioned Parquet (`.gz.parquet`).
2. **Transfer (ODS):** Быстрый процессинг и заливка данных из MinIO в реляционную СУБД с помощью высокопроизводительного embedded-движка **DuckDB** (через расширения `httpfs` и `postgres`).
3. **Transformation (Staging & Data Marts):** Внутри PostgreSQL реализована идемпотентная схема расчёта витрин данных через промежуточный `stg`-слой.
4. **Orchestration:** Мониторинг зависимостей, расписание и управление состояниями между слоями контролируются через **Apache Airflow** с использованием `ExternalTaskSensor`.
5. **BI & Analytics:** Аналитические витрины подключены к **Metabase** для построения гео-дашбордов и статистических срезов.

---

## 🛠 Технологический стек

- **Оркестрация:** Apache Airflow 2.x
- **In-process SQL Engine:** DuckDB (fast parquet-to-postgres ingestion)
- **Объектное хранилище (Data Lake):** MinIO (S3-compatible storage)
- **Хранилище данных (DWH):** PostgreSQL 16+
- **BI & Визуализация:** Metabase
- **Инфраструктура:** Docker & Docker Compose
- **Язык разработки:** Python 3.11+, SQL

---

## 🗄 Слои данных (Data Modeling)

Архитектура хранилища разделена на независимые функциональные зоны:

- **Raw Layer (MinIO / S3):** Иммутабельный (неизменяемый) слой хранения сырых данных в формате `s3://prod/raw/earthquake/{YYYY-MM-DD}/{YYYY-MM-DD}_00-00-00.gz.parquet`.
- **ODS Layer (`ods` schema in PostgreSQL):** Детализированный слой оперативных данных (`fct_earthquake`). Хранит очищенные атомарные события о землетрясениях (координаты, глубина, магнитуда, тип датчиков).
- **Staging Layer (`stg` schema in PostgreSQL):** Временные таблицы (`tmp_*`), используемые для изоляции транзакций и подготовки инкрементов.
- **Data Marts (`dm` schema in PostgreSQL):** Аналитический слой для конечных пользователей и BI:
- `dm.fct_count_day_earthquake`: Суточная динамика и частота сейсмических событий.
- `dm.fct_avg_day_earthquake`: Средняя сила магнитуды по дням.

---

## ⚙️ Ключевые инженерные решения

- **Идемпотентность пайплайнов:** Трансформация данных в витрины использует паттерн _Drop-Create-Delete-Insert_:

1. Создание временной таблицы инкремента в схеме `stg`.
2. Очистка старых данных за интервал (`DELETE ... WHERE date IN (...)`).
3. Атомарная вставка свежих данных.
4. Очистка временных структур.
   Это предотвращает дублирование при перезапусках DAG (`catchup` / `backfill`).

- **Эффективность DuckDB:** Использование DuckDB для считывания паркетов из S3 и прямой записи в PostgreSQL исключает необходимость загружать гигабайты данных в память Airflow Worker в виде Pandas-датафреймов.
- **Слабая связанность пайплайнов (Loose Coupling):** Пайплайн разделен на независимые DAG-и (`raw_from_api_to_s3`, `raw_from_s3_to_pg`, расчет витрин), синхронизируемые через `ExternalTaskSensor` в режиме `reschedule` (не блокирует слоты воркеров).

---

## 📁 Структура репозитория

```text
├── dags/
│   ├── raw_from_api_to_s3.py         # Выгрузка из API в MinIO
│   ├── raw_from_s3_to_pg.py          # Загрузка Parquet из S3 в ODS Postgres (DuckDB)
│   ├── fct_count_day_earthquake.py   # Построение витрины подсчета событий
│   └── fct_avg_day_earthquake.py     # Построение витрины средних значений магнитуд
├── docker-compose.yaml               # Инфраструктура (Airflow, Postgres, MinIO, Metabase)
├── sql/
│   ├── init_db.sql                   # Инициализация схем (ods, stg, dm) и DDL таблиц
├── config/                           # Конфигурационные файлы сервисов
└── README.md

```

---

## 🚀 Развертывание и быстрый старт

### 1. Требования

- Docker Engine `>= 24.0.0`
- Docker Compose `>= 2.20.0`

### 2. Клонирование и запуск контейнеров

```bash
git clone https://github.com/your-username/earthquake_data_eng_project.git
cd earthquake_data_eng_project

# Запуск всей инфраструктуры
docker compose up -d

```

### 3. Настройка Airflow

После старта контейнеров перейдите в UI Airflow (`http://localhost:8080`) и настройте:

1. **Variables:**

- `access_key`: MinIO Access Key
- `secret_key`: MinIO Secret Key
- `pg_password`: Пароль от DWH PostgreSQL

2. **Connections:**

- `postgres_dwh`: Соединение с целевой базой PostgreSQL

---

## 📊 Визуализация (Metabase)

UI доступен по адресу `http://localhost:3000`.

Подключите базу данных `postgres_dwh` (схема `dm`) для построения графиков:

- **Тепловая карта (Heatmap):** Эпицентры сейсмической активности по координатам (`latitude`, `longtitude`).
- **Временной ряд (Time Series):** Тренд средней магнитуды и пиковых активностей (`dm.fct_avg_day_earthquake`).
- **KPI Card:** Общее число землетрясений за выбранный период (`dm.fct_count_day_earthquake`).
