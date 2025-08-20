import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator

# Import our custom operator
from operators.rick_and_morty_to_s3_operator import RickAndMortyToS3Operator

@dag(
    dag_id="rick_and_morty_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    tags=["rick_and_morty", "portfolio"],
    doc_md="""
    ## Rick and Morty Data Pipeline
    This DAG gets character data from the Rick and Morty API, saves it to an S3 bucket,
    and then copies it into a Postgres database.
    """
)
def rick_and_morty_pipeline():
    """
    This pipeline handles getting Rick and Morty data and loading it into our database.
    """
    S3_BUCKET = "your-s3-bucket-name" # IMPORTANT: Change this to your S3 bucket
    S3_KEY = "rick_and_morty_characters.json"
    POSTGRES_CONN_ID = "postgres_default"
    AWS_CONN_ID = "aws_default"

    # Task 1: Get data from the API and save it to an S3 bucket.
    get_characters_and_save_to_s3 = RickAndMortyToS3Operator(
        task_id="get_characters_and_save_to_s3",
        conn_id="rick_and_morty_api", # The API connection you'll set up in Airflow
        s3_bucket=S3_BUCKET,
        s3_key=S3_KEY,
        aws_conn_id=AWS_CONN_ID
    )

    # Task 2: Create the table in Postgres if it doesn't exist yet.
    # This lets us safely re-run the pipeline without errors.
    create_characters_table = PostgresOperator(
        task_id="create_characters_table",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="""
            CREATE TABLE IF NOT EXISTS characters (
                id INT PRIMARY KEY,
                name VARCHAR(255),
                status VARCHAR(50),
                species VARCHAR(100),
                gender VARCHAR(50),
                origin_name VARCHAR(255),
                location_name VARCHAR(255),
                image VARCHAR(255),
                created TIMESTAMP
            );
        """
    )
    
    # Task 3: Copy the data from the S3 file into our Postgres table.
    load_s3_to_postgres = S3ToSqlOperator(
        task_id="load_s3_to_postgres",
        s3_bucket=S3_BUCKET,
        s3_key=S3_KEY,
        sql_conn_id=POSTGRES_CONN_ID,
        table="characters",
        parser_config={
            "file_format": "ndjson",
            "json_kwargs": {
                "mapping": {
                    "id": "id",
                    "name": "name",
                    "status": "status",
                    "species": "species",
                    "gender": "gender",
                    "origin_name": "origin.name", # Handles nested JSON fields
                    "location_name": "location.name",
                    "image": "image",
                    "created": "created"
                }
            }
        },
        aws_conn_id=AWS_CONN_ID
    )

    # Task 4: A simple check to make sure we actually loaded data.
    # The pipeline will fail here if the table is empty, which is a good thing.
    @task.short_circuit
    def run_data_quality_check():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        record_count = hook.get_first("SELECT COUNT(*) FROM characters;")[0]
        
        if record_count > 0:
            print(f"✅ Data quality check passed. Found {record_count} characters.")
            return True
        else:
            print("❌ Data quality check failed. The table is empty!")
            return False

    # Define the order of the tasks
    get_characters_and_save_to_s3 >> create_characters_table >> load_s3_to_postgres >> run_data_quality_check()

# Run the function to create the DAG
rick_and_morty_pipeline()