import json
import sys
from datetime import datetime

import requests
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import SparkSession, SQLContext
from pyspark.sql.functions import col

# In this job, you will use pure pyspark dataframes syntax to extract the data
# Initialize Glue context and Spark session
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",        
        "target_path",
        "api_url",
        "api_start_date",
        "api_end_date",
    ],
)
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Function to fetch data from API
def fetch_data_from_api(api_url: str):
    # Use the `requests.get()` method to perform a GET request to the `api_url` endpoint
    response = requests.get(api_url)
    # See that when the response status code is 200 is the moment in which the data is actually retrieved
    if response.status_code == 200:
        return response.json()
    else:
        print(f"Response status code: {response.status_code}")
        response.raise_for_status()

# Parameters
api_url = args["api_url"]
request_start_date = args["api_start_date"]
request_end_date = args["api_end_date"]
target_path = args["target_path"]
current_timestamp = datetime.now().strftime("%Y-%m-%d")
print(f"Current Timestamp: {current_timestamp}")

# Build request URL
request_api_url = (
    f"{api_url}?start_date={request_start_date}&end_date={request_end_date}"
)
print(f"request_api_url: {request_api_url}")

# Fetch data from API
request_data = fetch_data_from_api(request_api_url)

# Transform to Spark DataFrame
api_data_df = spark.read.json(sc.parallelize([json.dumps(request_data)]))

# Coalesce dataframes to a single partition to avoid many small files
api_data_df = api_data_df.coalesce(1)

# Show dataframe schema
api_data_df.printSchema()

# Write dataframe to S3
api_data_df.write.mode("overwrite").json(f"{target_path}/{current_timestamp}/")

# Commit job
job.commit()
