import pandas as pd
import secrets
import string
import uuid

valid_chars = string.ascii_uppercase + string.digits

def create_ids():
    return {"".join(secrets.choice(valid_chars) for _ in range(4)) for _ in range(1000)}

id_iter = iter(create_ids())
df = pd.read_csv("/Users/anthonyfong/Downloads/UCSFIntracranialRese_DATA_2025-07-22_1440.csv")
id_map = {}

for index in range(df.shape[0]):
    row = df.iloc[index]
    number = row["record_id"]
    if (new_id := id_map.get(number, None)) is None:
        new_id = next(id_iter)
        id_map[number] = new_id

    df.loc[index, "record_id"] = new_id
    if row["redcap_event_name"] == "demographics_arm_1":
        df.loc[index, "ucsf_id"] = new_id
        df.loc[index, "ucsf_guid"] = str(uuid.uuid4().hex)

df.to_csv("example.csv", index=False)
