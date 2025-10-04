# In Cloud Composer, add apache-airflow-providers-snowflake to PYPI Packages
from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from datetime import timedelta
from datetime import datetime
import snowflake.connector
import requests

'''
# Retrieving credentials from Colab

account= userdata.get('snowflake_account')
password= userdata.get('snowflake_password')
user_id= userdata.get('snowflake_userid')
vantage_api_key= userdata.get('vantage_api_key')

'''

def return_snowflake_conn():

    # Initialize the SnowflakeHook
    hook= SnowflakeHook(snowflake_conn_id="snowflake_hw_5_viraat")

    # Execute the query and fetch results
    conn=hook.get_conn()
    return conn.cursor()

@task
def extract_transform_last_90d_price(stock_symbols):
    
    if isinstance(stock_symbols,str):
        stock_symbols= [stock_symbols]
    
    vantage_api_key= Variable.get('Vantage_API_Key')
    all_results=[]

    for stock_symbol in stock_symbols:

        try:
            url=f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={stock_symbol}&apikey={vantage_api_key}"
            r=requests.get(url)
            data= r.json()

            if "Time Series (Daily)" not in data:
                print(f"Error fetching data for  {stock_symbol}: {data.get('Error Message','No time series data found')}")
                continue 

            stock_results= []     # empty list for now to hold the 90 days of stock info (open, high, low, close, volume)

            for d in data["Time Series (Daily)"]:
                stock_info = data["Time Series (Daily)"][d]
                stock_info["Date"] = d
                stock_info["Stock Symbol"] = stock_symbol
                stock_results.append(stock_info)
                # an example of data["Time Series (Daily)"][d] is:
                # {'1. open': '117.3500', '2. high': '119.6600', '3. low': '117.2500', '4. close': '117.8700', '5. volume': '286038878', "date": "2024-09-17", "stock symbol": "META"}
            
            all_results.extend(stock_results)
        
        except Exception as e:
            print(f"Error processing {stock_symbol}: {str(e)} ")
            continue

    return all_results


@task
def load_records_into_snowflake(results):
   con = return_snowflake_conn()

   target_table= "USER_DB_MARMOT.RAW.STOCKS_DATA"
   try:
       con.execute("BEGIN;")
       con.execute(f"""CREATE TABLE IF NOT EXISTS {target_table} (
        symbol STRING,
        date DATE,
        open FLOAT,
        high FLOAT,
        low FLOAT,
        close FLOAT,
        volume INT,
        PRIMARY KEY(symbol,date));""")
       con.execute(f"DELETE FROM {target_table};")

       for r in results:
            open = r["1. open"]
            high = r["2. high"]
            low = r["3. low"]
            close = r["4. close"]
            volume = r["5. volume"]
            date = r["Date"]
            stock_sym = r["Stock Symbol"]
            sql= f"INSERT INTO {target_table} (symbol, date, open, high, low, close, volume) VALUES ('{stock_sym}', '{date}', {open}, {high}, {low}, {close}, {volume});"
            con.execute(sql)
       con.execute("COMMIT;")
   except Exception as e:
       con.execute("ROLLBACK")
       print(e)
       raise e



with DAG(
    dag_id='HW5_FetchStockData_viraat',  # Gives the DAG a unique identifier
    start_date= datetime(2025,10,4),    # Tells Airflow the earliest date the DAG should run.
    catchup=False,                      # Controls whether Airflow should “backfill” missed runs.
    tags=['ETL'],                       # Helps organize/search DAGs in the Airflow UI.
    schedule= '30 2 * * *'                           # Sets the cron schedule for the DAG,  Format is: minute hour day month day_of_week
) as dag:

    # Defining stock symbol and calling the function
    stock_symbols=["META","AAPL"]   

    price_list= extract_transform_last_90d_price(stock_symbols)
    load_records_into_snowflake(price_list)

def check_table_stats(table):
    con = return_snowflake_conn()
    result = con.execute(f"SELECT * FROM {table}")
    df = con.fetch_pandas_all()
    print(df.head())
    print(len(df))
    con.close()
check_table_stats("USER_DB_MARMOT.RAW.STOCKS_DATA")   
