import pandas as pd

df=pd.read_parquet(r"C:\Users\Ishika\words-drift\data\processed\economics\RC_2010-01_word_count.parquet")
df = df.rename(columns={"count": "subreddit_count"})
print(df.head())