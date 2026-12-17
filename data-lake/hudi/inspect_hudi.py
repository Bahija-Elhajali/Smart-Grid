import os
import boto3
from botocore.config import Config

bucket = os.getenv("S3_BUCKET", "smartgrid-final")
endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")

client = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    config=Config(s3={"addressing_style": "path"})
)

key = "silver/mesures_hudi_v2/.hoodie/hoodie.properties"

response = client.get_object(
    Bucket=bucket,
    Key=key
)

content = response["Body"].read().decode("utf-8")

print("Bucket:", bucket)
print("Table:", key)
print("=" * 60)

for line in content.splitlines():
    if any(word in line.lower() for word in (
        "recordkey",
        "precombine",
        "partition",
        "table.name",
        "table.type",
        "keygenerator",
        "merge"
    )):
        print(line)

print("HUDI_INSPECTION_OK")
