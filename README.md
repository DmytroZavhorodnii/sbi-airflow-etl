# SBI Airflow ETL

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.1.0-informational)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)
![SQL Server](https://img.shields.io/badge/SQL%20Server-2022-red)

Kompletny projekt demonstracyjny Apache Airflow 3 integrujący się z MS SQL Server, PostgreSQL i DuckDB. Zawiera przykłady ETL pipeline'ów bazujących na bazie danych AdventureWorks.

## 📋 Spis treści

- [Opis projektu](#opis-projektu)
- [Wymagania](#wymagania)
- [Instalacja i uruchomienie](#instalacja-i-uruchomienie)
- [Struktura projektu](#struktura-projektu)
- [Dostępne DAGi](#dostępne-dagi)
- [Konfiguracja](#konfiguracja)
- [Zasoby](#zasoby)

## 📚 Opis projektu

Projekt zawiera:
- **Apache Airflow 3.1.0** - Orchestration platform do zarządzania workflow'ami
- **SQL Server 2022** - Źródło danych (baza AdventureWorks)
- **PostgreSQL 15** - Backend bazy danych dla Airflow
- **DuckDB** - Lokalna baza danych dla data warehouse
- **LocalExecutor** - Executor Airflow dla równoległego wykonania tasków

Projekt demonstruje praktyczne scenariusze ETL, zaawansowane funkcje Airflow 3 i integrację z MS SQL Server.

## 🛠️ Wymagania

- Docker Desktop
- Docker Compose
- Git (opcjonalnie)

## 🚀 Instalacja i uruchomienie

### 1. Klonuj repozytorium
```bash
git clone https://github.com/yourusername/sbi-airflow-etl.git
cd sbi-airflow-etl
```

### 2. Uruchom kontenery
```bash
docker-compose up -d
```

Pierwszy start może potrwać 2-3 minuty aż wszystkie usługi będą gotowe.

### 3. Dostęp do Airflow UI
- **URL:** http://localhost:8080
- **Login:** admin
- **Hasło:** yCPRcRSVCshAnqmD

### 4. Weryfikacja SQL Servera
```bash
# Sprawdzenie dostępu do SQL Server
./check_password.sh  # Linux/Mac
check_password.bat   # Windows
```

## 📂 Struktura projektu

```
sbi-airflow-etl/
├── dags/                          # Wszystkie DAGi Airflow
│   ├── 0_test_mssql.py           # Test połączenia MSSQL
│   ├── 1_example_mssql.py        # Przykład CRUD operacji
│   ├── 2_aw_product_etl_dag.py   # ETL produktów AdventureWorks
│   ├── 3_1_extract_aw.py         # Ekstrakcja danych
│   ├── 3_2_transform_aw.py       # Transformacja danych
│   ├── 3_3_load_aw.py            # Load do DuckDB
│   ├── branching_dependency.py   # Demo branching w Airflow
│   ├── communication_between_tasks.py # Demo XCom
│   ├── dlt_dbt_example.py        # Eksport do DuckDB
│   └── hybridDAG.py              # Hybrydowy DAG (przykład)
├── include/                       # Pliki pomocnicze
│   └── create_table.sql          # DDL dla tabel
├── backup/                        # Backup baz danych
│   └── AdventureWorks.bak        # Backup AdventureWorks
├── Dockerfile                     # Konfiguracja obrazu Airflow
├── docker-compose.yaml           # Orkiestracja kontenerów
├── restore_db.sql                # Skrypt inicjalizacyjny SQL Server
├── check_password.sh/bat         # Sprawdzenie dostępu do BD
└── README.md                     # Ten plik
```

## 🔄 Dostępne DAGi

### Podstawowe przykłady

**0_test_mssql.py** - Test połączenia
- Weryfikuje dostęp do SQL Servera
- Prosty SELECT 1 check

**1_example_mssql.py** - CRUD operacje
- Tworzenie tabel (Country, Users)
- Wstawianie danych przez MsSqlHook
- Tworzenie tabel z plików SQL
- Parametryzowane zapytania Jinja

### ETL Pipeline

**2_aw_product_etl_dag.py** - Kompletny ETL
- Extract: Pobieranie tabel Product, ProductSubcategory, ProductCategory
- Transform: Czyszczenie danych (fillna, rename) przez pandas
- Load: Łączenie w model prd_DimProduct

**3_1_extract_aw.py** - Ekstrakcja
- Tworzenie schematów raw/stg/dim w AWStaging
- Kopiowanie tabel do schematu raw

**3_2_transform_aw.py** - Transformacja
- Filtrowanie kolumn
- Obsługa wartości NULL
- Zapis do stg.DimProduct_Pandas → dim.prd_DimProduct

**3_3_load_aw.py** - Load
- Export z SQL Servera do adventure_works.duckdb
- Zapis jako mart.dim_product

### Zaawansowane funkcje Airflow 3

**branching_dependency.py** - Rozgałęzienie pipeline'u
- Demo @task.branch operator
- TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS (rejoin)

**communication_between_tasks.py** - Komunikacja między taskami
- XCom - przekazywanie danych (string, dict)
- Automatyczne i ręczne xcom_pull

## ⚙️ Konfiguracja

### SQL Server
- **Hosta:** sqlserver:1433 (z wewnątrz sieci Docker)
- **Port externy:** 2433
- **User:** sa
- **Hasło:** YourStrong!Pass123
- **Baza główna:** AdventureWorks
- **Baza staging:** AWStaging

### Airflow
- **Executor:** LocalExecutor
- **Backend DB:** PostgreSQL
- **Web UI:** http://localhost:8080

### Zmienne środowiskowe
W `docker-compose.yaml` można zmienić:
```yaml
environment:
  - AIRFLOW__CORE__LOAD_EXAMPLES=False  # Wyłącz przykłady Airflow
  - MSSQL_SA_PASSWORD=YourStrong!Pass123 # Zmień hasło SA
```

## 📖 Zasoby

- [Apache Airflow 3 Documentation](https://airflow.apache.org/docs/apache-airflow/3.1.0/)
- [Airflow Microsoft MSSQL Provider](https://airflow.apache.org/docs/apache-airflow-providers-microsoft-mssql/latest/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [SQL Server with Docker](https://learn.microsoft.com/en-us/sql/linux/quickstart-install-connect-docker)

## 💡 Tips & Tricks

### Przejrzenie logów DAGa
```bash
docker-compose logs -f airflow
```

### Podłączenie do SQL Servera z powłoki hosta
```bash
# Linux/Mac
sqlcmd -S localhost:2433 -U sa -P "YourStrong!Pass123"

# Lub za pomocą Azure Data Studio / SSMS
# Host: localhost,2433
# User: sa
```

### Czyszczenie projektu
```bash
docker-compose down -v  # Usuwa kontenery i voluminy
```

## 🤝 Wkład

Projekt jest przeznaczony do nauki i demonstracji. Zapraszamy do modyfikacji i eksperymentów!

## 📝 Licencja

MIT License - patrz plik LICENSE (jeśli istnieje)

---

**Autor:** SBI Team  
**Data utworzenia:** 2024  
**Wersja:** 1.0
