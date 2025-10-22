from os.path import join
import pandas as pd
from datetime import datetime, timedelta
from urllib.parse import quote
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.macros import ds_add


with DAG(
    'dados_climaticos',
    start_date=pendulum.datetime(2025, 10, 13, tz="UTC"),
    schedule_interval='0 0 * * 1',
    
) as dag:
 
    task_1 = BashOperator(
        task_id = 'cria_pasta',
        bash_command = 'mkdir -p "/home/aless/Documents/airflowalura/semana={{data_interval_end.strftime("%Y-%m-%d")}}"'
        
    )
    
    def extrair_dados_climaticos(data_interval_end):
        city = "São Paulo"
        api_key = "FNLCWKJWDMSS4DTRKPSW72AKU"

        city_encoded = quote(city)

        URL = join("https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/", f'{city_encoded}/{data_interval_end}/{ds_add(data_interval_end, 7)}?unitGroup=metric&include=days&key={api_key}&contentType=csv')

        dados = pd.read_csv(URL)

        file_path = f"/home/aless/Documents/airflowalura/semana={data_interval_end}/"


        dados.to_csv(file_path + "dados_climas_brutos.csv", index=False)
        dados[['datetime','tempmin', 'temp', 'tempmax']].to_csv(file_path + "temperaturas.csv", index=False)
        dados[['datetime','description', 'icon']].to_csv(file_path + "condicoes.csv", index=False)
        
    
    task_2 = PythonOperator(     
        task_id = 'baixar_dados_climaticos',
        python_callable= extrair_dados_climaticos,
        op_kwargs={'data_interval_end': '{{ data_interval_end.strftime("%Y-%m-%d") }}' }
    )

    task_1 >> task_2