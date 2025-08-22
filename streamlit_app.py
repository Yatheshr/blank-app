import streamlit as st
import json
import logging
import boto3
import pymongo
import requests
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from dateutil.relativedelta import relativedelta

# ------------------ Logger ------------------ #
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("MigrationDashboard")

# ------------------ Streamlit UI ------------------ #
st.set_page_config(page_title="SQL → MongoDB Migration", layout="wide")

st.title("📦 SQL Server → MongoDB Migration Tool")
st.markdown("Control and monitor migration jobs between SQL Server and MongoDB.")

# Sidebar inputs
st.sidebar.header("🔑 Job Parameters")
s3_bucket = st.sidebar.text_input("S3 Bucket Name")
sql_jdbc_url = st.sidebar.text_input("SQL JDBC URL")
sql_secret = st.sidebar.text_input("SQL DB Secret Name")
mongo_reporting_db = st.sidebar.text_input("Mongo Reporting DB")
mongo_crawler_db = st.sidebar.text_input("Mongo Crawler DB")
env = st.sidebar.selectbox("Environment", ["local", "dev", "stg", "prod"])
prod_parallel = st.sidebar.checkbox("Prod Parallel Mode", value=False)

# Action buttons
start_btn = st.sidebar.button("🚀 Start Migration")
show_pending_btn = st.sidebar.button("📋 Show Pending Jobs")

# ------------------ Backend Functions ------------------ #
def load_secret(secret_name):
    secrets_client = boto3.client("secretsmanager", region_name="us-east-1")
    response = secrets_client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])

def connect_to_mongo(mongo_db_name, secret_name=None, cert_file=None, is_aws=True):
    if is_aws and secret_name:
        creds = load_secret(secret_name)
        conn_str = (
            f"mongodb://{creds['username']}:{creds['password']}@{creds['host']}:{creds['port']}/"
            f"?authMechanism=DEFAULT&tls=true&tlsCAFile={cert_file}&retryWrites=false"
        )
        client = pymongo.MongoClient(conn_str)
    else:
        client = pymongo.MongoClient("mongodb://localhost:27017/")
    return client[mongo_db_name]

def fetch_pending_jobs(mongo_db):
    query = [
        {"$project": {"profileName": 1, "fromDate": 1, "toDate": 1, "lastRunEndDate": 1}},
        {"$match": {"$expr": {"$gt": ["$toDate", "$lastRunEndDate"]}}}
    ]
    return list(mongo_db["migration_logs"].aggregate(query))

def migrate_documents():
    st.info("Starting migration job...")
    try:
        spark_conf = SparkConf()
        spark_context = SparkContext.getOrCreate(conf=spark_conf)
        spark = SparkSession(spark_context)

        sql_creds = load_secret(sql_secret)
        gpp_reporting_db = connect_to_mongo(mongo_reporting_db, secret_name=None, is_aws=False)
        crawler_db = connect_to_mongo(mongo_crawler_db, secret_name=None, is_aws=False)

        pending_jobs = fetch_pending_jobs(gpp_reporting_db)
        if not pending_jobs:
            st.warning("No pending jobs found in migration_logs")
            return

        st.success(f"Found {len(pending_jobs)} pending jobs.")
        st.json(pending_jobs)

        # Dummy placeholder: replace with full migrate logic
        st.info("🚧 Migrating documents from SQL → MongoDB ... (simulation)")
        st.progress(100)

        logger.info("Migration completed successfully!")
        st.success("Migration completed successfully!")

    except Exception as e:
        logger.error("Error during migration", exc_info=True)
        st.error(str(e))

# ------------------ Button Actions ------------------ #
if show_pending_btn:
    st.subheader("Pending Migration Jobs")
    db = connect_to_mongo(mongo_reporting_db, secret_name=None, is_aws=False)
    jobs = fetch_pending_jobs(db)
    st.json(jobs)

if start_btn:
    migrate_documents()
