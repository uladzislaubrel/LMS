import os
import pandas as pd
from processor import optimized_transform
from rules.global_rule import FatalGlobalRule
from rules.bundle_rule import BundleFatalRule

def main():
    file_path = os.getenv("INPUT_FILE", "/data/data.csv")
    rules = [FatalGlobalRule(threshold=10),BundleFatalRule(threshold=10)]

    reader = pd.read_csv(file_path, chunksize=100_000, escapechar='\\')

    for chunk in reader:
        clean_df = optimized_transform(chunk)
        
        if not clean_df.empty:
            for rule in rules:
                # Внутри process происходит магия "дописывания в хвост"
                for alert in rule.process(clean_df):
                    print(alert)

if __name__ == "__main__":
    main()