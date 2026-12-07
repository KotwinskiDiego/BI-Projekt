import pandas as pd
from pipeline import config


def read_dataset(folder):
    files = sorted(folder.glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(path) for path in files], ignore_index=True)


print("BRONZE:")
print(read_dataset(config.BRONZE).head())

print("\nSILVER:")
print(read_dataset(config.SILVER).head())

print("\nQUARANTINE:")
quarantine = read_dataset(config.QUARANTINE)
if quarantine.empty:
    print("(brak odrzuconych)")
else:
    print(quarantine.head())
