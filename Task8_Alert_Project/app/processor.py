import pandas as pd

def optimized_transform(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [col.strip() for col in df.columns]
    # Ищем Error
    df = df[df['severity'].str.lower() == 'error'].copy()
    if df.empty:
        return df
    # Превращаем unix timestamp в дату
    df['dt'] = pd.to_datetime(df['date'], unit='s').astype('datetime64[ns]')
    return df.sort_values('dt')