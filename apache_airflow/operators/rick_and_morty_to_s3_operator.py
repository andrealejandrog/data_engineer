import json
from airflow.models.baseoperator import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from hooks.rick_and_morty_hook import RickAndMortyHook

class RickAndMortyToS3Operator(BaseOperator):
    #operator to extract data from Rick and Morty API and load it to S3
    template_fields = ("s3_bucket", "s3_key")

    def __init__(
        self,
        conn_id: str,
        s3_bucket: str,
        s3_key: str,
        aws_conn_id: str = "aws_default",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.aws_conn_id = aws_conn_id

    def execute(self, context):
        # use the RickAndMortyHook to get all characters
        hook = RickAndMortyHook(conn_id=self.conn_id)
        characters_data = hook.get_all_characters()
        self.log.info(f"we have extracted {len(characters_data)} from the API.")
        
        # 2. convert the data to newline-delimited JSON.
        ndjson_data = "\n".join([json.dumps(char) for char in characters_data])
        
        # 3. use the S3Hook to upload the data to S3
        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        self.log.info(f"Guardando datos en S3: s3://{self.s3_bucket}/{self.s3_key}")
        s3_hook.load_string(
            string_data=ndjson_data,
            key=self.s3_key,
            bucket_name=self.s3_bucket,
            replace=True,
        )
        self.log.info("data stored.")