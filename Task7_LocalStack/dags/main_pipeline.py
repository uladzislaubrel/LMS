import os
import boto3
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

DATA_DIR = "/opt/airflow/data/monthly"
SPARK_SCRIPT = "/opt/airflow/src/airflow/spark_jobs/metrics_calculator.py"
BUCKET_NAME = "helsinki-bikes"
ENDPOINT_URL = os.getenv("AWS_ENDPOINT_URL", "http://localstack-main:4566").strip().replace('\r', '')

def upload_to_s3(local_file_path, s3_key):
    """raw file to S3"""
    s3_client = boto3.client('s3', endpoint_url=ENDPOINT_URL, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    s3_client.upload_file(local_file_path, BUCKET_NAME, s3_key)
    print(f"Uploaded raw file to s3://{BUCKET_NAME}/{s3_key}")

def upload_folder_to_s3(local_folder_path, s3_prefix):
    """spark's results to S3"""
    s3_client = boto3.client('s3', endpoint_url=ENDPOINT_URL, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    
    for root, dirs, files in os.walk(local_folder_path):
        for file in files:
            if file.endswith(".csv"):
                local_path = os.path.join(root, file)
                s3_key = f"{s3_prefix}/{file}"
                s3_client.upload_file(local_path, BUCKET_NAME, s3_key)
                print(f"Uploaded processed metric to s3://{BUCKET_NAME}/{s3_key}")

with DAG(
    dag_id='helsinki_dynamic_pipeline_final_from_DAGS',
    schedule_interval=None,
    start_date=datetime(2026, 4, 1),
    catchup=False,
    max_active_tasks=2 # Можно поставить 2, так как Лямбда теперь не блокирует Airflow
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
                    
                    s3_processed_prefix = f"processed_metrics/{clean_task_name}"

                    upload_raw_task = PythonOperator(
                        task_id=f"upload_raw_{clean_task_name}",
                        python_callable=upload_to_s3,
                        op_kwargs={'local_file_path': local_path, 's3_key': s3_raw_key}
                    )

                    spark_task = BashOperator(
                        task_id=f"spark_{clean_task_name}",
                        bash_command=f"""
                        export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && \
                        export PATH=$JAVA_HOME/bin:$PATH && \
                        export PYSPARK_SUBMIT_ARGS="--driver-memory 1g pyspark-shell" && \
                        python3 {SPARK_SCRIPT} "{spark_input}" "{spark_output_uri}"
                        """
                    )

                    upload_result_task = PythonOperator(
                        task_id=f"upload_result_{clean_task_name}",
                        python_callable=upload_folder_to_s3,
                        op_kwargs={'local_folder_path': local_spark_output_folder, 's3_prefix': s3_processed_prefix}
                    )

                    # Устанавливаем строгую цепочку. Обрати внимание: ВЫЗОВА ЛЯМБДЫ БОЛЬШЕ НЕТ!
                    upload_raw_task >> spark_task >> upload_result_task