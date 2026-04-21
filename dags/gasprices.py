from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import http.client
import pandas as pd
from sqlalchemy import create_engine

def fetch_gasprices(**kwargs):
    conn = http.client.HTTPSConnection("api.collectapi.com")

    headers = {
    'content-type': "application/json",
    'authorization': "apikey your_token"
    }

    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)

    res = conn.getresponse()
    data = res.read()

    decoded_data = (data.decode("utf-8"))

    kwargs['ti'].xcom_push(key ="raw_gas_data", value = decoded_data)

def transform_gasprices():
    raw_data = kwargs["ti"].xcom_pull(
        key = "raw_gas_data",
        task_ids = ""
    )
    parsed_data = json.loads(raw_data)

    cities_data = parsed_data['result']['cities']

    cities_df = pd.DataFrame(cities_data)

    cities_df = cities_df.drop(['lowername'], axis=1) 

    cities_df.rename(columns={'name': 'cities'})

    json_data = cities_df.to_json(orient='records')

    kwargs['ti'].xcom_push(keys='transformed_data', value=json_data)

def load_gasprices():
    data = kwargs['ti'].xcom_pull(task_ids='', key='transformed_data')

    df = pd.read_json(data, orient='records')
    pass
    engine = create_engine('postgres://postgres:12345@localhost:5432/postgres')

    df.to_sql('gas_prices', engine, if_exists='append', index=False)
    print("Gas prices stored in Postgresql")

with DAG(

) as dag:
    fetch = PythonOperator(
        task_id = 'fetching',
        python_callable = fetch_gasprices
    )

    transform = PythonOperator(
        task_id = 'transforming',
        python_callable = transform_gasprices
    )
    load = PythonOperator(
        task_id = 'loading',
        python_callable = load_gasprices
    )

fetch >> transform >> load