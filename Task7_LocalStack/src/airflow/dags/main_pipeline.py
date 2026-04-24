import os
import boto3
import json
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

DATA_DIR = "/opt/airflow/data/monthly"
SPARK_SCRIPT = "/opt/airflow/dags/spark_jobs/metrics_calculator.py"
BUCKET_NAME = "helsinki-bikes"
ENDPOINT_URL = os.getenv("AWS_ENDPOINT_URL", "http://localstack-main:4566").strip().replace('\r', '')
def trigger_lambda_directly(s3_prefix, **kwargs):
    import boto3
    import json
    import os
    import time
    
    ENDPOINT_URL = 'http://localstack-main:4566'
    AWS_CONFIG = {
        'endpoint_url': ENDPOINT_URL,
        'aws_access_key_id': 'test',
        'aws_secret_access_key': 'test',
        'region_name': 'us-east-1'
    }
    
    s3 = boto3.client('s3', **AWS_CONFIG)
    lam = boto3.client('lambda', **AWS_CONFIG)
    bucket_name = "helsinki-bikes"
    
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=s3_prefix)
    
    if 'Contents' not in response:
        print(f"Empty {s3_prefix}")
        return

    for obj in response['Contents']:
        file_key = obj['Key']
        if not file_key.endswith('.csv'): continue

        # Form JSON
        sns_message = {
            "Records": [
                {
                    "s3": {
                        "bucket": {"name": bucket_name},
                        "object": {"key": file_key}
                    }
                }
            ]
        }
        
        event_payload = {
            "Records": [
                {
                    "Sns": {
                        "Message": json.dumps(sns_message)
                    }
                }
            ]
        }
        
        print(f"🚀 Вызываю Лямбду для: {file_key}")
        
        try:
            resp = lam.invoke(
                FunctionName='ProcessBikeMetrics',
                InvocationType='RequestResponse', 
                Payload=json.dumps(event_payload).encode('utf-8')
            )
            
            # read lambda's responce
            result = json.loads(resp['Payload'].read().decode('utf-8'))
            print(f"✅ Ответ Лямбды: {result}")
            
            if result.get('statusCode') != 200:
                raise Exception(f"Лямбда вернула ошибку: {result}")

        except Exception as e:
            print(f"⚠️ Ошибка при вызове: {str(e)}")
            # Если LocalStack перегружен, подождем 5 секунд и попробуем еще раз (один раз)
            time.sleep(5)
            print("Повторная попытка...")
            lam.invoke(
                FunctionName='ProcessBikeMetrics',
                InvocationType='RequestResponse',
                Payload=json.dumps(event_payload).encode('utf-8')
            )

def upload_to_s3(local_file_path, s3_key):
    """Load one raw file"""
    s3_client = boto3.client('s3', endpoint_url=ENDPOINT_URL, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    s3_client.upload_file(local_file_path, BUCKET_NAME, s3_key)
    print(f"Uploaded raw file to s3://{BUCKET_NAME}/{s3_key}")

def upload_folder_to_s3(local_folder_path, s3_prefix):
    """Load whole folder with resultsЗагружает всю папку с результатами Spark в S3"""
    s3_client = boto3.client('s3', endpoint_url=ENDPOINT_URL, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    
    # Сканируем папку с результатами
    for root, dirs, files in os.walk(local_folder_path):
        for file in files:
            # Игнорируем системные файлы Спарка, берем только csv
            if file.endswith(".csv"):
                local_path = os.path.join(root, file)
                # Формируем путь в корзине: processed_metrics/название_папки/файл.csv
                s3_key = f"{s3_prefix}/{file}"
                s3_client.upload_file(local_path, BUCKET_NAME, s3_key)
                print(f"Uploaded processed metric to s3://{BUCKET_NAME}/{s3_key}")

with DAG(
    dag_id='helsinki_dynamic_pipeline_v7',
    schedule_interval=None,
    start_date=datetime(2026, 4, 1),
    catchup=False,
    max_active_tasks=1,
    concurrency=1
) as dag:

    if os.path.exists(DATA_DIR):
        for root, dirs, files in os.walk(DATA_DIR):
            for file in files:
                if file.endswith(".csv"):
                    
                    local_path = os.path.join(root, file)
                    raw_folder_name = os.path.relpath(root, DATA_DIR)
                    safe_file_name = file.replace('.csv', '').replace('-', '_').replace('.', '_')
                    clean_task_name = f"{raw_folder_name}_{safe_file_name}".replace('/', '_').replace('=', '_')
                    
                    s3_raw_key = f"raw/{raw_folder_name}/{file}"
                    
                    spark_input = f"file://{local_path}" 
                    local_spark_output_folder = f"/opt/airflow/data/processed_metrics/{clean_task_name}"
                    spark_output_uri = f"file://{local_spark_output_folder}"
                    
                    # Путь в облаке, куда прилетят результаты (именно его ждет датчик!)
                    s3_processed_prefix = f"processed_metrics/{clean_task_name}"

                    # Шаг 1: Грузим сырые данные
                    upload_raw_task = PythonOperator(
                        task_id=f"upload_raw_{clean_task_name}",
                        python_callable=upload_to_s3,
                        op_kwargs={'local_file_path': local_path, 's3_key': s3_raw_key}
                    )

                    # Шаг 2: Считаем в Спарке
                    spark_task = BashOperator(
                        task_id=f"spark_{clean_task_name}",
                        bash_command=f"""
                        export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && \
                        export PATH=$JAVA_HOME/bin:$PATH && \
                        export PYSPARK_SUBMIT_ARGS="--driver-memory 1g pyspark-shell" && \
                        python3 {SPARK_SCRIPT} "{spark_input}" "{spark_output_uri}"
                        """
                    )

                    # Шаг 3: Грузим готовые метрики в S3 
                    upload_result_task = PythonOperator(
                        task_id=f"upload_result_{clean_task_name}",
                        python_callable=upload_folder_to_s3,
                        op_kwargs={'local_folder_path': local_spark_output_folder, 's3_prefix': s3_processed_prefix}
                    )

                    # Task for trigger lambda
                    trigger_lambda = PythonOperator(
                        task_id=f"trigger_lambda_{clean_task_name}",
                        python_callable=trigger_lambda_directly,
                        op_kwargs={'s3_prefix': s3_processed_prefix}
                    )


                    upload_raw_task >> spark_task >> upload_result_task >> trigger_lambda
