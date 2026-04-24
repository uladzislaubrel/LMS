import boto3

# Подключаемся к локальной DynamoDB (снаружи контейнера)
dynamo = boto3.resource(
    'dynamodb', 
    endpoint_url='http://localhost:4566', 
    aws_access_key_id='test', 
    aws_secret_access_key='test', 
    region_name='us-east-1'
)
table = dynamo.Table('helsinki_metrics')

try:
    response = table.scan()
    items = response.get('Items', [])
    
    if not items:
        print("📭 База данных пока пуста. Ждем окончания работы пайплайна...")
    else:
        print("\n📊 ОТЧЕТ ПО МЕТРИКАХ ХЕЛЬСИНКИ (DYNAMODB) 📊\n")
        print(f"{'ДАТА / МЕСЯЦ':<15} | {'ТИП МЕТРИКИ':<25} | {'ЗНАЧЕНИЕ'}")
        print("-" * 60)
        
        # Сортируем данные сначала по дате, потом по типу метрики
        sorted_items = sorted(items, key=lambda x: (x['metric_date'], x['metric_type']))
        
        for item in sorted_items:
            # Выводим красивую ровную табличку
            print(f"{item['metric_date']:<15} | {item['metric_type']:<25} | {item['value']}")
            
        print("-" * 60)
        print(f"Всего загружено записей: {len(items)}")
        
except Exception as e:
    print(f"Ошибка при чтении базы: {e}")