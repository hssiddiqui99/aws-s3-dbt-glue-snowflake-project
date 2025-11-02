AWS Glue + S3 + Snowflake + dbt (Raw → Transform → Mart)
https://www.loom.com/share/64b1dae6d5d045e9a1d68140e246563c
<img width="856" height="281" alt="image" src="https://github.com/user-attachments/assets/f04064bb-e31e-42b8-9db6-d422851b75a4" />


This project uses AWS Glue to pull JSON from a public API (hosted on GitHub), lands it in S3, then uses Snowflake + dbt to build Raw, Transform, and Mart layers. Finally, a dbt Cloud Job deploys to a production database.

Stack: AWS Glue (Python Shell), S3, Snowflake (Storage Integration + Stage), dbt Cloud.

0) Prereqs

AWS account with permission to create: IAM Role, S3 bucket, Glue Job

Snowflake account with ACCOUNTADMIN, warehouse COMPUTE_WH

dbt Cloud via Snowflake Partner Connect (free developer plan is fine)

1) AWS — Glue IAM Role

Create an IAM role for Glue to write to S3.

Trust policy (Glue service assumes the role):

{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["sts:AssumeRole"],
    "Principal": { "Service": ["glue.amazonaws.com"] }
  }]
}


Attach policies:

AmazonS3FullAccess

CloudWatchLogsFullAccess

Name it something like gluerole.

2) AWS — S3 Bucket

Create a bucket (e.g., de-glueproject-bucket) and a folder, e.g. data/.

3) AWS — Glue Job (Python Shell)

Create an ETL job → Script editor → Python shell and paste this script:

import boto3
import requests
from botocore.exceptions import NoCredentialsError, PartialCredentialsError

github_url = "https://raw.githubusercontent.com/deacademygit/project-data/refs/heads/main/country_details.json"
bucket_name = "your_bucket_name"          # <-- set your bucket
s3_key = "data/country_details.json"      # folder/key in S3

def fetch_data_from_github_and_upload_to_s3(github_url, bucket_name, s3_key):
    try:
        resp = requests.get(github_url)
        if resp.status_code == 200:
            s3 = boto3.client('s3')
            s3.put_object(Bucket=bucket_name, Key=s3_key, Body=resp.content)
            print(f"File uploaded to s3://{bucket_name}/{s3_key}")
        else:
            print(f"Failed to fetch file from GitHub. Status {resp.status_code}")
    except (NoCredentialsError, PartialCredentialsError) as e:
        print(f"AWS credentials issue: {e}")
    except requests.exceptions.RequestException as e:
        print(f"HTTP error: {e}")
    except Exception as e:
        print(f"Unexpected error: {e}")

fetch_data_from_github_and_upload_to_s3(github_url, bucket_name, s3_key)


Job details:

Name: e.g., glue-fetch-country-details

IAM Role: gluerole

Run the job and confirm country_details.json appears in s3://<bucket>/data/.

4) Snowflake — Storage Integration, Stage, and Copy Table

Open a Snowflake worksheet and run:

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

-- Project DB
CREATE OR REPLACE DATABASE GLUEDB;
USE DATABASE GLUEDB;
USE SCHEMA PUBLIC;

-- Storage Integration (replace placeholders)
CREATE OR REPLACE STORAGE INTEGRATION GLUE_S3_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'Your_snowflake_role_arn_from_aws'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<your-bucket>/data/');

-- Capture IAM user & external id to set in AWS trust
DESC INTEGRATION GLUE_S3_INT;

-- Stage pointing to the S3 folder
CREATE OR REPLACE STAGE GLUEDB.PUBLIC.GLUE_S3_STAGE
  STORAGE_INTEGRATION = GLUE_S3_INT
  URL = 's3://<your-bucket>/data/';

-- Validate stage (should list country_details.json)
LS @GLUEDB.PUBLIC.GLUE_S3_STAGE;

-- Copy table (variant container for raw JSON)
CREATE OR REPLACE TABLE GLUEDB.PUBLIC.COUNTRY_DETAILS_CP (DATA VARIANT);


In AWS IAM, update the trust relationship of the Snowflake-assumable role using the STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID from DESC INTEGRATION.

5) dbt Cloud — Setup via Partner Connect

Open Partner Connect in Snowflake and activate dbt.

In dbt Cloud, update the Snowflake connection/credentials to:

Database: GLUEDB

Warehouse: COMPUTE_WH

Role: ACCOUNTADMIN

Schema: PUBLIC

Initialize project and commit.

6) dbt — Macros and Variables

macros/generate_schema_name.sql

{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set default_schema = target.schema -%}
  {%- if custom_schema_name is none -%}
    {{ default_schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}


macros/copy_into_snowflake.sql

{% macro copy_json(table_nm) %}
-- Clear copy table
delete from {{ var('target_db') }}.{{ var('target_schema') }}.{{ table_nm }};

-- Copy JSON from stage into copy table (VARIANT)
copy into {{ var('target_db') }}.{{ var('target_schema') }}.{{ table_nm }}
from (select $1 as DATA from @{{ var('stage_name') }})
file_format = (type = json)
force = true;
{% endmacro %}


dbt_project.yml (vars section)

vars:
  target_db: GLUEDB
  target_schema: PUBLIC
  stage_name: GLUEDB.PUBLIC.GLUE_S3_STAGE

7) dbt — Raw Model

models/raw/country_details_raw.sql

{{
  config({
    "materialized": "table",
    "pre_hook": copy_json('COUNTRY_DETAILS_CP'),
    "schema": "RAW"
  })
}}

with country_details_raw as (
  select
    x.value as SOURCE_DATA,
    current_timestamp(6) as INSERT_DTS
  from {{ source('country','COUNTRY_DETAILS_CP') }} a,
  lateral flatten (a.data) x
)
select
  cast(SOURCE_DATA as variant) as SOURCE_DATA,
  cast(INSERT_DTS as timestamp(6)) as INSERT_DTS
from country_details_raw


models/raw/raw.yml

version: 2

models:
  - name: country_details_raw
    description: "dbt model to create the country detail raw table"
    columns:
      - name: source_data
        description: "The primary key for this table"
        tests:
          - unique
          - not_null

sources:
  - name: country
    database: GLUEDB
    schema: PUBLIC
    tables:
      - name: COUNTRY_DETAILS_CP


Run:

dbt build


Validate:

SELECT * FROM GLUEDB.RAW.COUNTRY_DETAILS_RAW;

8) dbt — Transform Model

models/transform/country_details_transform.sql

{{
  config({
    "materialized": "table",
    "schema": "TRANSFORM"
  })
}}

with country_details_transform as (
  select
    SOURCE_DATA:name:official::varchar   as COUNTRY_OFFICIAL_NAME,
    SOURCE_DATA:name:common::varchar     as COUNTRY_COMMON_NAME,
    SOURCE_DATA:latlng::varchar          as COUNTRY_LATLNG,
    con.value::varchar                   as COUNTRY_CONTINENT_NAME,
    SOURCE_DATA:region::varchar          as COUNTRY_REGION_NAME,
    SOURCE_DATA:subregion::varchar       as COUNTRY_SUBREGION_NAME,
    SOURCE_DATA:capital::varchar         as COUNTRY_CAPITAL_NAME,
    SOURCE_DATA:capitalInfo:latlng::varchar as COUNTRY_CAPITAL_LATLNG,
    SOURCE_DATA:area::int                as COUNTRY_TOTAL_AREA,
    SOURCE_DATA:population::int          as COUNTRY_POPULATION,
    cur.key::varchar                     as COUNTRY_CURRENCY,
    cur.value:name::varchar              as COUNTRY_CURRENCY_NAME,
    cur.value:symbol::varchar            as COUNTRY_CURRENCY_SYMBOL,
    SOURCE_DATA:flags:png::varchar       as COUNTRY_FLAG,
    SOURCE_DATA:maps:googleMaps::varchar as COUNTRY_MAP,
    SOURCE_DATA:languages::varchar       as COUNTRY_LANGUAGE,
    SOURCE_DATA:startOfWeek::varchar     as COUNTRY_START_OF_WEEK,
    SOURCE_DATA:unMember::boolean        as COUNTRY_UN_MEMBER_STATUS,
    SOURCE_DATA:car:side::varchar        as COUNTRY_DRIVING_LANE,
    current_timestamp(6)                 as INSERT_DTS
  from {{ ref('country_details_raw') }} a,
       lateral flatten (a.source_data:continents) con,
       lateral flatten (a.source_data:currencies) cur
)
select * from country_details_transform


models/transform/transform.yml

version: 2

models:
  - name: country_details_transform
    description: "dbt model to create the country details transform table"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        description: "The primary key combination for this table"
        tests:
          - unique
          - not_null


Run & validate:

dbt build

SELECT * FROM GLUEDB.TRANSFORM.COUNTRY_DETAILS_TRANSFORM;

9) dbt — Mart Models (by Continent)

Create models/mart/ and add the following files (each materialized as a table in schema MART):

Antarctica — country_details_antarctica.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_antarctica as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'ANTARCTICA'
)
select * from country_details_antarctica


North America — country_details_north_america.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_north_america as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'NORTH AMERICA'
)
select * from country_details_north_america


South America — country_details_south_america.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_south_america as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'SOUTH AMERICA'
)
select * from country_details_south_america


Europe — country_details_europe.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_europe as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'EUROPE'
)
select * from country_details_europe


Africa — country_details_africa.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_africa as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'AFRICA'
)
select * from country_details_africa


Asia — country_details_asia.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_asia as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'ASIA'
)
select * from country_details_asia


Oceania — country_details_oceania.sql

{{
  config({ "materialized": "table", "schema": "MART" })
}}
with country_details_oceania as (
  select * from {{ ref('country_details_transform') }}
  where upper(COUNTRY_CONTINENT_NAME) = 'OCEANIA'
)
select * from country_details_oceania


models/mart/mart.yml

version: 2

models:
  - name: country_details_antarctica
    description: "mart table for Antarctica"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['Antarctica'] } }

  - name: country_details_north_america
    description: "mart table for North America"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['North America'] } }

  - name: country_details_south_america
    description: "mart table for South America"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['South America'] } }

  - name: country_details_europe
    description: "mart table for Europe"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['Europe'] } }

  - name: country_details_africa
    description: "mart table for Africa"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['Africa'] } }

  - name: country_details_asia
    description: "mart table for Asia"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['Asia'] } }

  - name: country_details_oceania
    description: "mart table for Oceania"
    columns:
      - name: "(country_common_name||country_continent_name||country_currency_name)"
        tests: [unique, not_null]
      - name: country_continent_name
        tests: { accepted_values: { values: ['Oceania'] } }


Run & validate:

dbt build

SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_AFRICA;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_ANTARCTICA;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_ASIA;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_EUROPE;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_NORTH_AMERICA;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_OCEANIA;
SELECT * FROM GLUEDB.MART.COUNTRY_DETAILS_SOUTH_AMERICA;

10) dbt — Production Deployment (GLUEDB_PRODUCTION)

Create a new Snowflake database for production:

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

CREATE OR REPLACE DATABASE GLUEDB_PRODUCTION;


In dbt Cloud → Deploy → Environments:

Create Production environment

Connection: same Snowflake connection, but Database = GLUEDB_PRODUCTION

Deployment credentials: Schema = PUBLIC (test connection → save)

In dbt Cloud → Deploy → Jobs:

Create job: glue-dbt-snowflake-job

Environment: Production

Commands: dbt build

Run now, then verify tables in GLUEDB_PRODUCTION:

SELECT table_name, row_count
FROM information_schema.tables
WHERE table_catalog = 'GLUEDB_PRODUCTION'
  AND table_type = 'BASE TABLE'
ORDER BY table_name;

Validation Summary

Glue Job status: Succeeded, file present in S3 /data/country_details.json

Snowflake: LS @GLUEDB.PUBLIC.GLUE_S3_STAGE shows the file

dbt: dbt build succeeds; tables present in GLUEDB.RAW/TRANSFORM/MART

dbt Job: builds to GLUEDB_PRODUCTION, tables populated
