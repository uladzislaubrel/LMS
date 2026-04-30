import json
import boto3
import os
import pandas as pd
from urllib.parse import unquote_plus

LOCALSTACK_ENDPOINT = os.environ.get('AWS_ENDPOINT_URL', 'http://localstack-main:4566')

def lambda_handler(event, context):
    print("LAMBDA STARTED: Clean NoSQL Design")
    s3_client = boto3.client('s3', endpoint_url=LOCALSTACK_ENDPOINT)
    dynamodb = boto3.resource('dynamodb', endpoint_url=LOCALSTACK_ENDPOINT)
    table = dynamodb.Table('helsinki_metrics')

    for record in event.get('Records', []):
        try:
            sqs_body = json.loads(record['body'])
            sns_message = json.loads(sqs_body['Message'])
            if 'Records' not in sns_message: continue
            
            s3_info = sns_message['Records'][0]['s3']
            bucket = s3_info['bucket']['name']
            file_key = unquote_plus(s3_info['object']['key'])
            
            response = s3_client.get_object(Bucket=bucket, Key=file_key)
            df = pd.read_csv(response['Body'])
            if df.empty: continue
            
            parts = file_key.split('/')[-2].split('_')
            year, month = parts[1], parts[3].zfill(2)
            month_date = f"{year}-{month}"

            with table.batch_writer() as batch:
                for _, row in df.iterrows():
                    level = str(row.get('metric_level'))
                    
                    # 1. СТАНЦИИ: Записываем ТОЛЬКО количество
                    if level == 'STATION':
                        station = str(row.get('station_name', 'Unknown'))
                        if station in ['0', 'Unknown', 'nan']: continue
                        
                        batch.put_item(Item={
                            'metric_date': month_date,
                            'metric_type': f"STATION#{station}",
                            'departure_count': str(int(row.get('departure_count', 0) if pd.notna(row.get('departure_count')) else 0)),
                            'return_count': str(int(row.get('return_count', 0) if pd.notna(row.get('return_count')) else 0))
                        })
                        
                    # 2. ДНИ: Записываем ТОЛЬКО 4 метрики (скорость, темп, дистанция, длительность)
                    elif level == 'DAILY':
                        date_val = str(row.get('date_val'))
                        if date_val == 'nan': continue
                        
                        batch.put_item(Item={
                            'metric_date': date_val,
                            'metric_type': 'DAILY_OVERALL',
                            'avg_speed': str(round(row.get('avg_speed', 0), 4)),
                            'avg_temp': str(round(row.get('avg_temp', 0), 1)),
                            'avg_distance': str(round(row.get('avg_distance', 0), 2)),
                            'avg_duration': str(round(row.get('avg_duration', 0), 2))
                        })
                        
                    # 3. МЕСЯЦ: Записываем ТОЛЬКО 4 метрики
                    elif level == 'MONTHLY':
                        batch.put_item(Item={
                            'metric_date': month_date,
                            'metric_type': 'MONTHLY_OVERALL',
                            'avg_speed': str(round(row.get('avg_speed', 0), 4)),
                            'avg_temp': str(round(row.get('avg_temp', 0), 1)),
                            'avg_distance': str(round(row.get('avg_distance', 0), 2)),
                            'avg_duration': str(round(row.get('avg_duration', 0), 2))
                        })

        except Exception as e:
            print(f"Error: {str(e)}")
            raise e 

    return {'statusCode': 200, 'body': 'Success'}