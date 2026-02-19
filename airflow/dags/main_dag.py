from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
import requests
import json
import boto3 # we are importing the boto3 library to interact with AWS services like S3. It is a python library used for communication with AWS services
import psycopg2 # we are importing the psycopg2 library to interact with PostgreSQL databases. It is a popular PostgreSQL database adapter for the Python programming language.
import os 
from datetime import datetime 

TMP_DIR = "/tmp"  # local temp storage inside Airflow container

# the configuration section where we define constants and settings for our DAG
S3_BUCKET = "data" # we are defining a variable called S3_BUCKET and assigning it the value "data". This variable will be used to specify the name of the S3 bucket where we want to store our data.
S3_ENDPOINT = "http://rustfs:9000" # we are defining a variable called S3_ENDPOINT and assigning it the value "http://rustfs:9000". This variable will be used to specify the endpoint URL for our S3-compatible storage service.
S3_ACCESS_KEY = "rustfsadmin" # we are defining a variable called S3_ACCESS_KEY and assigning it the value "rustfsadmin". This variable will be used to specify the access key for our S3-compatible storage service.
S3_SECRET_KEY = "rustfsadmin" # we are defining a variable called S3_SECRET_KEY and assigning it the value "rustfsadmin". This variable will be used to specify the secret key for our S3-compatible storage service.

# Airflow Postgres connection info. Declaring connection parameters for Postgres database
POSTGRES_CONN = {  # we are defining a dictionary called POSTGRES_CONN to store the connection information for our PostgreSQL database.
    "host": "postgres",  # we are specifying the host for our PostgreSQL database. In this case, it is "postgres", which is the Docker service name for our PostgreSQL container.
    "port": 5432,  # we are specifying the port number for our PostgreSQL database. The default port for PostgreSQL is 5432.
    "dbname": "airflow",  # we are specifying the name of the database we want to connect to. In this case, it is "airflow".
    "user": "airflow",  # we are specifying the username for our PostgreSQL database. In this case, it is "airflow".
    "password": "airflow"  # we are specifying the password for our PostgreSQL database. In this case, it is "airflow".
    
}

# We need to establish connections to S3 and Postgres, so we create helper functions for that.
def get_s3_client(): # we are defining a function called get_s3_client to create and return an S3 client using the boto3 library.
    return boto3.client( # we are using the boto3 library to create a client for interacting with S3-compatible storage services.
        "s3", # we are specifying that we want to create an S3 client.
        endpoint_url=S3_ENDPOINT, # we are passing the endpoint URL for our S3-compatible storage service.
        aws_access_key_id=S3_ACCESS_KEY, # we are passing the access key for our S3-compatible storage service.
        aws_secret_access_key=S3_SECRET_KEY # we are passing the secret key for our S3-compatible storage service.
    )

def get_pg_conn(): # we are defining a function called get_pg_conn to create and return a connection to our PostgreSQL database using the psycopg2 library.
    return psycopg2.connect( # we are using the psycopg2 library to create a connection to our PostgreSQL database.
        host=POSTGRES_CONN["host"], # we are passing the host for our PostgreSQL database.
        port=POSTGRES_CONN["port"], # we are passing the port number for our PostgreSQL database.
        dbname=POSTGRES_CONN["dbname"], # we are passing the name of the database we want to connect to.
        user=POSTGRES_CONN["user"], # we are passing the username for our PostgreSQL database.
        password=POSTGRES_CONN["password"] # we are passing the password for our PostgreSQL database.
    )

# function to extract data from the API
def extract_api(**context): # we are defining a function called extract_api to extract raw data from an API and save it locally. context parameter allows us to access runtime information and pass data between tasks in Airflow.
    response = requests.get("https://fakestoreapi.com/products") # we are hitting a get request to the API and storing the response in a variable called response
    response.raise_for_status() # we are checking if the response status is okay, if not it will raise an error
    data= response.json() # we are converting the response to json format and storing it in a variable called data
    
    run_id = context["run_id"] # we are getting the run_id from the context dictionary and storing it in a variable called run_id. The run_id is a unique identifier for each execution of the DAG.
    raw_path = os.path.join(TMP_DIR, f"products_raw_{run_id}.json") # we are creating a file path for the raw data by joining the TMP_DIR with a filename that includes the run_id. This ensures that each execution of the DAG will save its data to a unique file.
    with open(raw_path, "w") as file: 
        json.dump(data, file)
        
    print(f"[Extract] Saved raw data to {raw_path}") # we are printing a message to indicate that the raw data has been saved to the specified path.  

# function to transform the data and profile it    
def transform_and_profile(**context): # we are defining a function called transform_and_profile to partition the data into good and bad ratings and save metrics locally. context parameter allows us to access runtime information and pass data between tasks in Airflow.
    """Partition data into good/bad rating and save metrics locally."""
    run_id = context["run_id"] # we are getting the run_id from the context dictionary and storing it in a variable called run_id. The run_id is a unique identifier for each execution of the DAG.
    raw_path = os.path.join(TMP_DIR, f"products_raw_{run_id}.json") # we are creating a file path for the raw data by joining the TMP_DIR with a filename that includes the run_id. This ensures that each execution of the DAG will read its data from the correct file.

# we are opening the raw data file and loading its contents into a variable called raw. This allows us to work with the data in memory for further processing.
    with open(raw_path) as f: 
        raw = json.load(f)

# we are initializing two empty lists, good_rating and bad_rating, to store products with good and bad ratings respectively. We are also initializing a metrics dictionary to keep track of the total count of products, as well as the count of good and bad ratings.
    good_rating = []
    bad_rating = []
    metrics = {
        "total_count": len(raw),
        "good_rating_count": 0,
        "bad_rating_count": 0
    }

# we are iterating through each product in the raw data. For each product, we are checking its rating and count of reviews. If the count of reviews is less than 50, we skip that product. If the rating is 4 or higher, we consider it a good rating and add it to the good_rating list and increment the good_rating_count in the metrics. Otherwise, we consider it a bad rating and add it to the bad_rating list and increment the bad_rating_count in the metrics.    
    for p in raw:
        rating = p.get("rating", {})
        rate = rating.get("rate", 0)
        count = rating.get("count", 0)

        if count < 50:
            continue  # skip products with fewer than 50 reviews

        if rate >= 4:
            good_rating.append(p)
            metrics["good_rating_count"] += 1
        else:
            bad_rating.append(p)
            metrics["bad_rating_count"] += 1  
            
    # Save full data for S3. We are creating a file path for the cleaned data by joining the TMP_DIR with a filename that includes the run_id. This ensures that each execution of the DAG will save its cleaned data to a unique file. We are then opening this file in write mode and dumping the raw data into it in JSON format.
    clean_path = os.path.join(TMP_DIR, f"products_clean_{run_id}.json")
    with open(clean_path, "w") as f:
        json.dump(raw, f) 
        
    # Save partitioned data for Postgres. We are creating file paths for the good and bad rating data by joining the TMP_DIR with filenames that include the run_id. This ensures that each execution of the DAG will save its partitioned data to unique files. We are then opening these files in write mode and dumping the good_rating and bad_rating lists into them in JSON format.
    good_path = os.path.join(TMP_DIR, f"products_good_rating_{run_id}.json")
    bad_path = os.path.join(TMP_DIR, f"products_bad_rating_{run_id}.json")
    with open(good_path, "w") as f:
        json.dump(good_rating, f)
    with open(bad_path, "w") as f:
        json.dump(bad_rating, f) 
        
    # Save metrics. We are creating a file path for the metrics data by joining the TMP_DIR with a filename that includes the run_id. This ensures that each execution of the DAG will save its metrics to a unique file. We are then opening this file in write mode and dumping the metrics dictionary into it in JSON format.
    metrics_path = os.path.join(TMP_DIR, f"metrics_{run_id}.json")
    with open(metrics_path, "w") as f:
        json.dump(metrics, f)  
    
    # we are printing messages to indicate where the full data for S3, the good rating data for Postgres, and the bad rating data for Postgres have been saved. We are also printing the metrics dictionary to provide insights into the data transformation process.    
    print(f"[Transform] Saved full data for S3: {clean_path}")
    print(f"[Transform] Saved good rating for Postgres: {good_path}")
    print(f"[Transform] Saved bad rating for Postgres: {bad_path}")
    print(f"[Transform] Metrics: {metrics}")                      
    
# we are defining a function called load_to_s3 to upload the cleaned full data to RustFS S3. context parameter allows us to access runtime information and pass data between tasks in Airflow.    
def load_to_s3(**context):
    """Upload cleaned full data to RustFS S3."""
    run_id = context["run_id"] # we are getting the run_id from the context dictionary and storing it in a variable called run_id. The run_id is a unique identifier for each execution of the DAG.
    clean_path = os.path.join(TMP_DIR, f"products_clean_{run_id}.json") # we are creating a file path for the cleaned data by joining the TMP_DIR with a filename that includes the run_id. This ensures that each execution of the DAG will read its cleaned data from the correct file.

    s3 = get_s3_client() # we are calling the get_s3_client function to create an S3 client that we can use to interact with our S3-compatible storage service.
    s3_key = f"products_clean_{run_id}.json" # we are defining the S3 key for the file we want to upload. The S3 key is essentially the path within the S3 bucket where the file will be stored. In this case, we are using a filename that includes the run_id to ensure that each execution of the DAG will upload its cleaned data to a unique location in the S3 bucket.
    s3.upload_file(clean_path, S3_BUCKET, s3_key) # we are using the upload_file method of the S3 client to upload the cleaned data file to our S3 bucket. We are passing the local file path (clean_path), the name of the S3 bucket (S3_BUCKET), and the S3 key (s3_key) as arguments to this method.

    print(f"[S3] Uploaded {clean_path} to s3://{S3_BUCKET}/{s3_key}") 
    
# we are defining a function called decide_postgres_load to branch the workflow based on the metrics we calculated during the transformation step. This function will determine which tables to load into Postgres based on the counts of good and bad ratings. context parameter allows us to access runtime information and pass data between tasks in Airflow.     
def decide_postgres_load(**context):
    """Branching based on metrics: decide which tables to load."""
    run_id = context["run_id"]
    metrics_path = os.path.join(TMP_DIR, f"metrics_{run_id}.json")

    with open(metrics_path) as f: 
        metrics = json.load(f)

    tasks_to_run = [] # we are initializing an empty list called tasks_to_run to keep track of which tasks we need to execute based on the metrics.
    if metrics["good_rating_count"] > 0: # we are checking if the count of good ratings is greater than 0. If it is, we append the task name "load_good_rating" to the tasks_to_run list, indicating that we need to execute the task that loads good ratings into Postgres.
        tasks_to_run.append("load_good_rating") 
    if metrics["bad_rating_count"] > 0: # we are checking if the count of bad ratings is greater than 0. If it is, we append the task name "load_bad_rating" to the tasks_to_run list, indicating that we need to execute the task that loads bad ratings into Postgres.
        tasks_to_run.append("load_bad_rating")

    if not tasks_to_run: # we are checking if the tasks_to_run list is empty, which would mean that there are no good or bad ratings to load into Postgres. If this is the case, we return the string "skip_postgres", which can be used in Airflow to skip the Postgres loading tasks.
        return "skip_postgres"

    return tasks_to_run if len(tasks_to_run) > 1 else tasks_to_run[0] # we are returning the list of tasks to run if there is more than one task, or just the single task if there is only one. This allows us to dynamically determine which tasks to execute based on the metrics calculated during the transformation step.   

# we are defining a function called load_to_postgres_table to load the partitioned data into the appropriate Postgres table based on the table name and run_id. This function will read the corresponding JSON file for either good or bad ratings and insert the data into the specified Postgres table.
def load_to_postgres_table(table_name, run_id): # we are defining a function that takes in a table_name (either "good_rating" or "bad_rating") and a run_id to identify which data file to read and which table to load the data into.
    """Load partitioned data into Postgres table."""
    file_path = os.path.join(TMP_DIR, f"products_{table_name}_{run_id}.json") # we are creating a file path for the partitioned data by joining the TMP_DIR with a filename that includes the table_name and run_id. This ensures that each execution of the DAG will read the correct partitioned data file based on the table name and run_id.
    with open(file_path) as f: # we are opening the specified file in read mode and loading its contents into a variable called data. This allows us to work with the partitioned data in memory for further processing and loading into Postgres.
        data = json.load(f) 
# we are checking if the data variable is empty, which would mean that there are no records to load into the Postgres table. If this is the case, we print a message indicating that there is no data for the specified table and return from the function, effectively skipping the loading process for that table.
    if not data:
        print(f"[Postgres] No data for {table_name}")
        return

    conn = get_pg_conn() # we are calling the get_pg_conn function to create a connection to our PostgreSQL database.
    cur = conn.cursor() # we are creating a cursor object from the database connection, which allows us to execute SQL commands and interact with the database.

# we are executing a SQL command to create the specified table if it does not already exist. The table will have columns for id, title, price, category, rate, and review_count. The id column is set as the primary key to ensure that each record is unique.
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INT PRIMARY KEY,
            title TEXT,
            price NUMERIC,
            category TEXT,
            rate NUMERIC,
            review_count INT
        )
    """)

# we are iterating through each product in the data list. For each product, we are extracting the rating information and executing an SQL command to insert the product data into the specified Postgres table. If a record with the same id already exists, we update the existing record with the new data instead of inserting a duplicate.
    for p in data:
        rating = p.get("rating", {})
        cur.execute(f"""
            INSERT INTO {table_name} (id, title, price, category, rate, review_count)
            VALUES (%s, %s, %s, %s, %s, %s) 
            ON CONFLICT (id) DO UPDATE
            SET title = EXCLUDED.title,
                price = EXCLUDED.price,
                category = EXCLUDED.category,
                rate = EXCLUDED.rate,
                review_count = EXCLUDED.review_count
        """, (p["id"], p["title"], p["price"], p["category"], rating.get("rate"), rating.get("count")))

    conn.commit() # we are committing the transaction to the database to ensure that all changes are saved and made permanent.
    cur.close() # we are closing the cursor object to free up resources and ensure that we do not have any open cursors left after we are done executing our SQL commands.
    conn.close() # we are closing the database connection to free up resources and ensure that we do not have any open connections left after we are done loading data into Postgres.
    print(f"[Postgres] Loaded {len(data)} records into {table_name}")   
    
    
# -------------------------
# DAG DEFINITION
# -------------------------

with DAG(
    dag_id="main_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    description="ETL using RustFS as S3 system of record and Postgres for curated good/bad ratings"
) as dag:

    extract = PythonOperator(
        task_id="extract_api",
        python_callable=extract_api
    )

    transform = PythonOperator(
        task_id="transform_and_profile",
        python_callable=transform_and_profile
    )

    load_s3 = PythonOperator(
        task_id="load_to_s3",
        python_callable=load_to_s3
    )

    branch = BranchPythonOperator(
        task_id="branch_decision",
        python_callable=decide_postgres_load
    )

    load_good = PythonOperator(
        task_id="load_good_rating",
        python_callable=lambda **ctx: load_to_postgres_table("good_rating", ctx["run_id"]) # we are using a lambda function to pass the run_id from the context to the load_to_postgres_table function. 
    )

    load_bad = PythonOperator(
        task_id="load_bad_rating",
        python_callable=lambda **ctx: load_to_postgres_table("bad_rating", ctx["run_id"]) # we are using a lambda function to pass the run_id from the context to the load_to_postgres_table function.
    )

    skip_pg = EmptyOperator( # we are defining an EmptyOperator task called skip_pg. This task does not perform any actions and is used as a placeholder in the DAG to represent a skipped step in the workflow.
        task_id="skip_postgres"
    )

    # -------------------------
    # DEPENDENCIES
    # -------------------------
    extract >> transform
    transform >> load_s3
    transform >> branch
    branch >> [load_good, load_bad, skip_pg]
                   