#!/bin/bash
set -e
echo "Initioalisation AWS in LocalStack..."

# 1. Create buckets
awslocal s3 mb s3://helsinki-bikes || true

# 2. Create DB
awslocal dynamodb create-table \
    --table-name helsinki_metrics \
    --attribute-definitions AttributeName=metric_date,AttributeType=S AttributeName=metric_type,AttributeType=S \
    --key-schema AttributeName=metric_date,KeyType=HASH AttributeName=metric_type,KeyType=RANGE \
    --billing-mode PAY_PER_REQUEST || true

# 3. Create SNS and SQS
TOPIC_ARN=$(awslocal sns create-topic --name bike-events --query 'TopicArn' --output text)
QUEUE_URL=$(awslocal sqs create-queue --queue-name bike-queue --query 'QueueUrl' --output text)
QUEUE_ARN=$(awslocal sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

# Subscribe SQS to SNS
awslocal sns subscribe --topic-arn "$TOPIC_ARN" --protocol sqs --notification-endpoint "$QUEUE_ARN" > /dev/null

# Configure S3 trigger: throw signal into SNS if spark's results arrive
CONFIG_JSON='{"TopicConfigurations": [{"TopicArn": "'"$TOPIC_ARN"'", "Events": ["s3:ObjectCreated:*"], "Filter": {"Key": {"FilterRules": [{"Name": "prefix", "Value": "processed_metrics/"}]}}}]}'
awslocal s3api put-bucket-notification-configuration --bucket helsinki-bikes --notification-configuration "$CONFIG_JSON"

# 4. Set Pandas and lambda's deploy
echo "📦 Упаковка Лямбды и установка Pandas..."
BUILD_DIR="/tmp/lambda_build"
rm -rf "$BUILD_DIR" && mkdir -p "$BUILD_DIR"

# copy code
cp /opt/code/lambda/app.py "$BUILD_DIR/"

# install Pandas in lambda
pip install \
    --target "$BUILD_DIR" \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.10 \
    --only-binary=:all: \
    --upgrade \
    pandas==2.0.3 numpy==1.25.2
# archive
cd "$BUILD_DIR"
zip -r -q /tmp/function.zip .
cd - > /dev/null

echo "Lambda delpoy..."
awslocal lambda create-function \
    --function-name ProcessBikeMetrics \
    --runtime python3.10 \
    --zip-file fileb:///tmp/function.zip \
    --handler app.lambda_handler \
    --role arn:aws:iam::000000000000:role/lambda-role \
    --timeout 60

# Connect lambda to SQS
awslocal lambda create-event-source-mapping \
    --function-name ProcessBikeMetrics \
    --batch-size 1 \
    --event-source-arn "$QUEUE_ARN"

echo "📦📦📦 Infrastructure is ready!"