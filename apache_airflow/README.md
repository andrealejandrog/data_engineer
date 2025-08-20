Rick and Morty Data Pipeline 🌌
A simple but robust ETL pipeline built with Apache Airflow. This project pulls character data from the public Rick and Morty API, stages it in an AWS S3 bucket, and loads it into a PostgreSQL database.

This project showcases skills in data orchestration, custom Airflow components, data quality checks, and running infrastructure with Docker.

Core Technologies 🛠️
Apache Airflow: For orchestrating the entire workflow.

Docker: To create a reproducible environment for Airflow and Postgres.

Python: For custom logic, including a custom Airflow Hook and Operator.

AWS S3: Used as a staging area (data lake) for raw JSON data.

PostgreSQL: Used as the final data warehouse for the structured data.

Pipeline Architecture
The workflow is straightforward:

Extract & Load to S3: A custom RickAndMortyToS3Operator fetches all character data from the API (handling pagination automatically) and uploads it as a single NDJSON file to S3.

Create Table: A PostgresOperator ensures the target characters table exists in the database. This makes the pipeline safe to re-run.

Load S3 to Postgres: The S3ToSqlOperator efficiently copies the JSON data from S3 directly into the Postgres table, mapping the nested JSON fields to the correct columns.

Data Quality Check: A final Python task checks if the table has records. If the table is empty, the task fails, alerting us to a problem.

🚀 How to Run This Project
You'll need Docker and Docker Compose installed on your machine.

1. Setup
Clone the repository to your local machine:

Bash

git clone https://github.com/your-username/your-repo-name.git
cd your-repo-name
2. Configure Connections
Before you start, you'll need to set up your credentials in the Airflow UI once it's running.

AWS Credentials:

Conn ID: aws_default

Conn Type: Amazon Web Services

Provide your AWS Access Key ID and Secret Access Key.

API Connection:

Conn ID: rick_and_morty_api

Conn Type: HTTP

Host: https://rickandmortyapi.com

Also, don't forget to replace "your-s3-bucket-name" in the DAG file (dags/rick_and_morty_pipeline.py) with your actual S3 bucket name.

3. Run Airflow
Launch the Airflow and Postgres services using Docker Compose:

Bash

docker-compose up -d
Airflow will be available at http://localhost:8080. The default login is admin / admin. Once you're in, set up the connections mentioned above, enable the rick_and_morty_pipeline DAG, and trigger a run!