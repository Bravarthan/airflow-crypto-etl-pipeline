from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
import requests

COINS = ['bitcoin', 'ethereum', 'solana']

default_args = {
    'owner': 'intern_team',
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
}

# --- 1. EXTRACT ---
def extract_crypto_data(coin, ds, **kwargs):
    parsed_date = datetime.strptime(ds, '%Y-%m-%d')
    coingecko_date = parsed_date.strftime('%d-%m-%Y')
    url = f"https://api.coingecko.com/api/v3/coins/{coin}/history?date={coingecko_date}"

    response = requests.get(url)
    if response.status_code == 429:
        raise ValueError("Rate limit hit! Retrying...")
    response.raise_for_status()
    return response.json()

# --- 2. TRANSFORM ---
def transform_crypto_data(coin, ds, ti, **kwargs):
    raw_data = ti.xcom_pull(task_ids=f'process_crypto.extract_{coin}')
    market_data = raw_data.get('market_data', {})

    clean_data = {
        'date': ds,
        'coin': coin,
        'price_usd': market_data.get('current_price', {}).get('usd'),
        'market_cap_usd': market_data.get('market_cap', {}).get('usd'),
        'volume_usd': market_data.get('total_volume', {}).get('usd')
    }
    return clean_data

# --- 3. LOAD ---
def load_crypto_data(coin, ti, **kwargs):
    clean_data = ti.xcom_pull(task_ids=f'process_crypto.transform_{coin}')
    hook = PostgresHook(postgres_conn_id='target_db_conn')

    # Upsert query prevents duplicate data if the DAG is rerun
    insert_query = """
    INSERT INTO crypto_historical (date, coin, price_usd, market_cap_usd, volume_usd)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (date, coin) DO UPDATE SET
        price_usd = EXCLUDED.price_usd,
        market_cap_usd = EXCLUDED.market_cap_usd,
        volume_usd = EXCLUDED.volume_usd;
    """
    hook.run(insert_query, parameters=(
        clean_data['date'], clean_data['coin'], clean_data['price_usd'],
        clean_data['market_cap_usd'], clean_data['volume_usd']
    ))
    print(f"Loaded {coin} data for {clean_data['date']} into Postgres.")

# --- DAG DEFINITION ---
with DAG(
    dag_id='intern_crypto_history_pipeline',
    default_args=default_args,
    start_date=datetime(2026, 3, 11), # Backfill from a week ago
    schedule='@daily',
    catchup=True,
    tags=['finance', 'training'],
) as dag:

    start_pipeline = EmptyOperator(task_id='start_pipeline')

    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        conn_id='target_db_conn',
        sql="""
        CREATE TABLE IF NOT EXISTS crypto_historical (
            date DATE,
            coin VARCHAR(50),
            price_usd NUMERIC,
            market_cap_usd NUMERIC,
            volume_usd NUMERIC,
            PRIMARY KEY (date, coin)
        );
        """
    )

    with TaskGroup("process_crypto") as process_crypto:
        for coin in COINS:
            extract_task = PythonOperator(
                task_id=f'extract_{coin}',
                python_callable=extract_crypto_data,
                op_kwargs={'coin': coin},
            )
            transform_task = PythonOperator(
                task_id=f'transform_{coin}',
                python_callable=transform_crypto_data,
                op_kwargs={'coin': coin},
            )
            load_task = PythonOperator(
                task_id=f'load_{coin}',
                python_callable=load_crypto_data,
                op_kwargs={'coin': coin},
            )
            extract_task >> transform_task >> load_task

    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # DAG Flow
    start_pipeline >> create_table >> process_crypto >> end_pipeline
