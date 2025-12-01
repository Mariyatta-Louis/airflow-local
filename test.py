import boto3

import os

s3 = boto3.client(
    's3',
    aws_access_key_id = os.getenv('AWS_ACCESS_KEY_ID'),
    aws_secret_access_key = os.getenv('AWS_SECRET_ACCESS_KEY'),
    region_name = os.getenv('AWS_REGION', 'ap-southeast-2')
)
response = s3.list_objects_v2(Bucket='titan-airflow-test')
print(response)


#file_key = 'MemberDetailedProfile till 24-10-2025.xlsx'
