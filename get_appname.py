import pandas as pd


# Đọc JSON raw 1 ngày
df = pd.read_json("json/Filejson/20220401.json", lines=True)

# Xem danh sách AppName distinct
distinct_appnames = df["_source"].apply(lambda x: x["Appname"]).unique()
print("Appnames: ", distinct_appnames)

#

