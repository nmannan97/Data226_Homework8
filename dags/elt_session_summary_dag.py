from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

SNOWFLAKE_HOOK_PARAMS = {
    "account": "lvb17920",
    "database": "USER_DB_BISON",
    "schema": "RAW",
    "warehouse": "BISON_QUERY_WH",
    "role": "PUBLIC"
}

with DAG(
    dag_id="elt_session_summary_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    description="ELT DAG to create session_summary table in Snowflake",
) as dag:

    # 1️⃣ Create schema if it doesn't exist
    create_raw_schema = SQLExecuteQueryOperator(
        task_id="create_raw_schema",
        sql='CREATE SCHEMA IF NOT EXISTS "USER_DB_BISON"."RAW";',
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    # 2️⃣ Create table
    create_user_session_table = SQLExecuteQueryOperator(
        task_id="create_user_session_table",
        sql="""
        CREATE OR REPLACE TABLE "USER_DB_BISON"."RAW"."USER_SESSION_CHANNEL" (
            user_id STRING,
            session_id STRING,
            channel STRING
        );
        """,
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    # 3️⃣ Create stage
    create_stage = SQLExecuteQueryOperator(
        task_id="create_stage",
        sql='CREATE OR REPLACE STAGE "USER_DB_BISON"."RAW"."MY_STAGE";',
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    # 4️⃣ Load CSV into USER_SESSION_CHANNEL table
    load_user_session_data = SQLExecuteQueryOperator(
        task_id="load_user_session_data",
        sql="""
        COPY INTO "USER_DB_BISON"."RAW"."USER_SESSION_CHANNEL"
        FROM @USER_DB_BISON.RAW.MY_STAGE/user_session_channel.csv
        FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"');
        """,
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    # 5️⃣ Example for SESSION_TIMESTAMP table
    create_session_timestamp_table = SQLExecuteQueryOperator(
        task_id="create_session_timestamp_table",
        sql="""
        CREATE OR REPLACE TABLE "USER_DB_BISON"."RAW"."SESSION_TIMESTAMP" (
            session_id STRING,
            session_start TIMESTAMP,
            session_end TIMESTAMP
        );
        """,
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    load_session_timestamp_data = SQLExecuteQueryOperator(
        task_id="load_session_timestamp_data",
        sql="""
        COPY INTO "USER_DB_BISON"."RAW"."SESSION_TIMESTAMP"
        FROM @USER_DB_BISON.RAW.MY_STAGE/session_timestamp.csv
        FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"');
        """,
        conn_id="snowflake_conn",
        hook_params=SNOWFLAKE_HOOK_PARAMS
    )

    # ✅ Correct dependency chaining
    create_raw_schema >> [create_user_session_table, create_session_timestamp_table] 
    create_stage >> [load_user_session_data, load_session_timestamp_data]
    create_user_session_table >> load_user_session_data
    create_session_timestamp_table >> load_session_timestamp_data
