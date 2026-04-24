import boto3
import json
import zipfile
import io
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

ENDPOINT_URL = 'http://localstack-main:4566'
AWS_CONFIG = {
    'endpoint_url': ENDPOINT_URL,
    'aws_access_key_id': 'test',
    'aws_secret_access_key': 'test',
    'region_name': 'us-east-1'
}

def setup_full_infrastructure():
    s3 = boto3.client('s3', **AWS_CONFIG)
    sns = boto3.client('sns', **AWS_CONFIG)
    lambda_client = boto3.client('lambda', **AWS_CONFIG)
    dynamodb = boto3.client('dynamodb', **AWS_CONFIG)

    bucket_name = "helsinki-bikes"
    topic_name = "bike-metrics-notifications"
    function_name = "ProcessBikeMetrics"

    # 1. Сreate S3 Bucket
    try: s3.create_bucket(Bucket=bucket_name)
    except: pass

    # 2. Create SNS Topic
    topic_arn = sns.create_topic(Name=topic_name)['TopicArn']

    # 3. Configure S3 Notification
    s3.put_bucket_notification_configuration(
        Bucket=bucket_name,
        NotificationConfiguration={'TopicConfigurations': [{'TopicArn': topic_arn, 'Events': ['s3:ObjectCreated:*'], 'Filter': {'Key': {'FilterRules': [{'Name': 'prefix', 'Value': 'processed_metrics/'}]}}}]}
    )

    # 4. Deploy Lambda Function 
    LAMBDA_CODE = """import json, boto3, io, os, csv
from collections import defaultdict

def lambda_handler(event, context):
    print("🚀 LAMBDA V3: ALL METRICS & MONTHLY AGGREGATION")
    try:
        endpoint = f"http://{os.environ.get('LOCALSTACK_HOSTNAME', 'localhost')}:4566"
        s3_client = boto3.client('s3', endpoint_url=endpoint)
        dynamo = boto3.resource('dynamodb', endpoint_url=endpoint)
        table = dynamo.Table('helsinki_metrics')

        sns_msg = json.loads(event['Records'][0]['Sns']['Message'])
        bucket = sns_msg['Records'][0]['s3']['bucket']['name']
        processed_key = sns_msg['Records'][0]['s3']['object']['key']
        
        # Extract year and month
        parts = processed_key.split('/')[-2].split('_')
        year = parts[1]
        month_str = parts[3].zfill(2) # "10" or "05"
        month_num = parts[3].lstrip('0') or '0' # "10" or "5"
        
        raw_prefix = f"raw/year={year}/month={month_num}/"
        response = s3_client.list_objects_v2(Bucket=bucket, Prefix=raw_prefix)
        raw_key = response['Contents'][0]['Key']
        
        obj = s3_client.get_object(Bucket=bucket, Key=raw_key)
        content = obj['Body'].read().decode('utf-8')
        
        # Dicts for daily and monthly aggregation
        daily_stats = defaultdict(lambda: {'dist': 0.0, 'dur': 0.0, 'temp': 0.0, 'count': 0})
        monthly_stats = {'dist': 0.0, 'dur': 0.0, 'temp': 0.0, 'count': 0}
        
        reader = csv.DictReader(io.StringIO(content))
        
        for row in reader:
            dep_time = row.get('departure')
            if not dep_time: continue
            
            date = dep_time.split('T')[0] # Date YYYY-MM-DD
            dist = float(row.get('distance (m)', 0) or 0)
            dur = float(row.get('duration (sec.)', 0) or 0)
            temp = float(row.get('Air temperature (degC)', 0) or 0)
            
            # Gather days
            daily_stats[date]['dist'] += dist
            daily_stats[date]['dur'] += dur
            daily_stats[date]['temp'] += temp
            daily_stats[date]['count'] += 1
            
            # Gather whole month
            monthly_stats['dist'] += dist
            monthly_stats['dur'] += dur
            monthly_stats['temp'] += temp
            monthly_stats['count'] += 1

        # Write data into DynamoDB isung batch
        with table.batch_writer() as batch:
            # 1. Daily metrics
            for date, s in daily_stats.items():
                cnt = s['count']
                if cnt > 0:
                    # Speed to km per hour
                    avg_speed = round((s['dist']/1000) / (s['dur']/3600), 4) if s['dur'] > 0 else 0
                    avg_temp = round(s['temp'] / cnt, 1)
                    avg_dist = round(s['dist'] / cnt, 2)
                    avg_dur = round(s['dur'] / cnt, 2)
                    
                    batch.put_item(Item={'metric_date': date, 'metric_type': 'daily_avg_speed', 'value': str(avg_speed)})
                    batch.put_item(Item={'metric_date': date, 'metric_type': 'daily_avg_temp', 'value': str(avg_temp)})
                    batch.put_item(Item={'metric_date': date, 'metric_type': 'daily_avg_distance', 'value': str(avg_dist)})
                    batch.put_item(Item={'metric_date': date, 'metric_type': 'daily_avg_duration', 'value': str(avg_dur)})

            # 2. Monthly metrics
            m_cnt = monthly_stats['count']
            if m_cnt > 0:
                m_date = f"{year}-{month_str}" # Save as "2016-10"
                m_avg_speed = round((monthly_stats['dist']/1000) / (monthly_stats['dur']/3600), 4) if monthly_stats['dur'] > 0 else 0
                m_avg_temp = round(monthly_stats['temp'] / m_cnt, 1)
                m_avg_dist = round(monthly_stats['dist'] / m_cnt, 2)
                m_avg_dur = round(monthly_stats['dur'] / m_cnt, 2)
                
                batch.put_item(Item={'metric_date': m_date, 'metric_type': 'monthly_avg_speed', 'value': str(m_avg_speed)})
                batch.put_item(Item={'metric_date': m_date, 'metric_type': 'monthly_avg_temp', 'value': str(m_avg_temp)})
                batch.put_item(Item={'metric_date': m_date, 'metric_type': 'monthly_avg_distance', 'value': str(m_avg_dist)})
                batch.put_item(Item={'metric_date': m_date, 'metric_type': 'monthly_avg_duration', 'value': str(m_avg_dur)})

        print(f"✅ SAVED ALL METRICS FOR {year}-{month_str}")
        return {'statusCode': 200}
    except Exception as e:
        print(f"❌ ERROR: {str(e)}")
        return {'statusCode': 500}
"""
    zip_output = io.BytesIO()
    with zipfile.ZipFile(zip_output, 'w') as zf:
        info = zipfile.ZipInfo('process_notification.py')
        info.external_attr = 0o777 << 16
        zf.writestr(info, LAMBDA_CODE)

    try: lambda_client.delete_function(FunctionName=function_name)
    except: pass

    lambda_client.create_function(
        FunctionName=function_name, Runtime='python3.8',
        Role='arn:aws:iam::000000000000:role/lambda-role',
        Handler='process_notification.lambda_handler',
        Code={'ZipFile': zip_output.getvalue()}
    )

    # 5. Subscribe
    sns.subscribe(TopicArn=topic_arn, Protocol='lambda', Endpoint=f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}")

    # 6. DynamoDB Tables
    for t_name in ['helsinki_raw_data', 'helsinki_metrics']:
        try:
            dynamodb.create_table(
                TableName=t_name,
                KeySchema=[{'AttributeName': 'metric_date' if 'metrics' in t_name else 'trip_id', 'KeyType': 'HASH'}, 
                           {'AttributeName': 'metric_type' if 'metrics' in t_name else 'departure_time', 'KeyType': 'RANGE'}],
                AttributeDefinitions=[{'AttributeName': 'metric_date' if 'metrics' in t_name else 'trip_id', 'AttributeType': 'S'},
                                      {'AttributeName': 'metric_type' if 'metrics' in t_name else 'departure_time', 'AttributeType': 'S'}],
                ProvisionedThroughput={'ReadCapacityUnits': 5, 'WriteCapacityUnits': 5}
            )
        except: pass

with DAG(dag_id='infra_setup_ultimate', start_date=datetime(2026, 4, 1), schedule_interval=None, catchup=False) as dag:
    PythonOperator(task_id='deploy_everything', python_callable=setup_full_infrastructure)