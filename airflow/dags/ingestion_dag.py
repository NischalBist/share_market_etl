import requests
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime

# CONSTANTS LATER TO BE REPLACED WITH ENV VARIABLES
COMPANIES_URL = "https://nepalipaisa.com/api/GetCompanies"
SHARE_PRICE_URL = "https://nepalipaisa.com/api/GetTodaySharePrice"

API_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://nepalipaisa.com/",
    "X-Requested-With": "XMLHttpRequest",
}

POSTGRES_CONN_ID = "postgres_dwh"
SCHEMA = "raw"
COMPANIES_TABLE = "companies"
SHARE_PRICE_TABLE = "share_prices"
SHARE_SUMMARY_TABLE = "share_summary"

@dag(
    dag_id="ingestion_dag",
    schedule=None,
    start_date=datetime(2026, 7, 7),
    catchup=False,
    tags=["ingestion", "nepalipaisa"],
)
def ingestion_dag():

    @task
    def create_raw_schema():
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA};")

    @task
    def fetch_companies() -> list[dict]:
        response = requests.post(
            COMPANIES_URL, 
            headers=API_HEADERS, 
            json=[], 
            timeout=60
        )

        response.raise_for_status()
        result = response.json()

        companies = result.get("result", [])

        if not companies:
            raise ValueError(f"Failed to fetch companies: {result.get('message')!r}")
        
        print(f"Fetched {len(companies)} companies.")

        return companies

    @task
    def load_companies(companies: list[dict]) -> int:
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        hook.run(f"""
                CREATE TABLE IF NOT EXISTS {SCHEMA}.{COMPANIES_TABLE} (
                    company_id INTEGER,
                    company_name  TEXT,
                    stock_symbol TEXT,
                    sector_id INTEGER,
                    sector_name TEXT,
                    _loaded_at TIMESTAMP DEFAULT now()
                );
        """) 

        hook.run(f"TRUNCATE TABLE {SCHEMA}.{COMPANIES_TABLE};")

        rows = [
            (
                c.get("companyId"),
                c.get("companyName"),
                c.get("stockSymbol"),
                c.get("sectorId"),
                c.get("sectorName"),
            )
            for c in companies
        ]

        hook.insert_rows(
            table=f"{SCHEMA}.{COMPANIES_TABLE}",
            rows=rows,
            target_fields=[
                "company_id",
                "company_name",
                "stock_symbol",
                "sector_id",
                "sector_name",
            ],
            commit_every=500
        )

        print(f"Inserted {len(rows)} companies into {SCHEMA}.{COMPANIES_TABLE}.")

        return len(rows)


    @task
    def fetch_share_prices(**context) -> dict:
        dag_run = context.get("dag_run")
        trade_date = (dag_run.conf or {}).get("trade_date") if dag_run else None
        trade_date = trade_date or context["ds"]


        response = requests.get(
            SHARE_PRICE_URL, 
            params={"stockSymbol": "", "tradeDate": trade_date}, 
            headers=API_HEADERS, 
            timeout=60
        )

        response.raise_for_status()

        result = response.json().get("result") or {}

        stocks = result.get("stocks", [])
        summary = result.get("summary") or {}

        print(f"Fetched {len(stocks)} share prices and summary for trade date {trade_date}.")

        # The summary has no date of its own; tag it with the actual trade date
        # from the stocks (falls back to the requested date when the market is closed).

        actual_trade_dates = sorted({s.get("tradeDate") for s in stocks if s.get("tradeDate")})
        summary_trade_date = actual_trade_dates[-1] if actual_trade_dates else trade_date

        return {
            "stocks": stocks,
            "summary": summary,
            "summary_trade_date": summary_trade_date,
        }

    @task 
    def load_share_prices(data: dict) -> int:
        stocks = data.get("stocks", [])

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        hook.run(f"""
                CREATE TABLE IF NOT EXISTS {SCHEMA}.{SHARE_PRICE_TABLE} (
                    stock_symbol TEXT,
                    company_name TEXT,
                    amount NUMERIC,
                    max_price NUMERIC,
                    min_price NUMERIC,
                    no_of_transactions INTEGER,
                    difference_rs NUMERIC,
                    ltv NUMERIC,
                    opening_price NUMERIC,
                    percentage_change NUMERIC,
                    previous_closing NUMERIC,
                    closing_price NUMERIC,
                    volume NUMERIC,
                    as_of_date TIMESTAMP,
                    as_of_date_string TEXT,
                    data_type TEXT,
                    trade_date TEXT,
                    _loaded_at TIMESTAMP DEFAULT now()
                );        
        """)

        if not stocks:
            print(f"No share prices to insert for non-trading date.")
            return 0
        
        trade_dates = sorted({s.get("tradeDate") for s in stocks if s.get("tradeDate")})

        for td in trade_dates:
            hook.run(f"DELETE FROM {SCHEMA}.{SHARE_PRICE_TABLE} WHERE trade_date = %s;",
            parameters=(td,),        
        )

        rows = [
            (
                s.get("stockSymbol"),
                s.get("companyName"),
                s.get("amount"),
                s.get("maxPrice"),
                s.get("minPrice"),
                s.get("noOfTransactions"),
                s.get("differenceRs"),
                s.get("ltv"),
                s.get("openingPrice"),
                s.get("percentageChange"),
                s.get("previousClosing"),
                s.get("closingPrice"),
                s.get("volume"),
                s.get("asOfDate"),
                s.get("asOfDateString"),
                s.get("dataType"),
                s.get("tradeDate")
            )
            for s in stocks
        ]

        hook.insert_rows(
            table=f"{SCHEMA}.{SHARE_PRICE_TABLE}",
            rows=rows,
            target_fields=[
                "stock_symbol",
                "company_name",
                "amount",
                "max_price",
                "min_price",
                "no_of_transactions",
                "difference_rs",
                "ltv",
                "opening_price",
                "percentage_change",
                "previous_closing",
                "closing_price",
                "volume",
                "as_of_date",
                "as_of_date_string",
                "data_type",
                "trade_date"
            ],
            commit_every=500
        )

        print(f"Inserted {len(rows)} share prices into {SCHEMA}.{SHARE_PRICE_TABLE}.")
        return len(rows)
    
    @task
    def load_share_summary(data: dict) -> int:
        summary = data.get("summary", {})
        trade_date = data.get("summary_trade_date")

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        hook.run(f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA}.{SHARE_SUMMARY_TABLE} (
                trade_date TEXT,
                total_amount NUMERIC,
                total_shares NUMERIC,
                total_txns NUMERIC,
                _loaded_at TIMESTAMP DEFAULT now()
            );     
        """)

        if not summary or trade_date is None:
            print(f"No share summary to insert for non-trading date.")
            return 0
    
        hook.run(f"DELETE FROM {SCHEMA}.{SHARE_SUMMARY_TABLE} WHERE trade_date = %s;",
            parameters=(trade_date,),
        )

        rows = [
            (
                trade_date,
                summary.get("totalAmount"),
                summary.get("totalShares"),
                summary.get("totalTxns"),
            )
        ]

        hook.insert_rows(
            table=f"{SCHEMA}.{SHARE_SUMMARY_TABLE}",
            rows=rows,
            target_fields=[
                "trade_date",
                "total_amount",
                "total_shares",
                "total_txns",
            ],
            commit_every=500
        )

        print(f"Inserted share summary for trade date {trade_date} into {SCHEMA}.{SHARE_SUMMARY_TABLE}.")
        return len(rows)



    schema_task = create_raw_schema()

    companies_result = load_companies(fetch_companies())
    share_data = fetch_share_prices()
    prices_result = load_share_prices(share_data)
    summary_result = load_share_summary(share_data)

    schema_task >> companies_result
    schema_task >> prices_result
    schema_task >> summary_result


ingestion_dag()