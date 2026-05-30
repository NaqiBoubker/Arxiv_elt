import pandas as pd
from datetime import datetime, date
from casandra.cassandra_connection import CassandraConnection

CHUNK_SIZE = 400  # rows per parquet file

import os
OUTPUT_DIR = "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)
# -----------------------------
# Normalization functions
# -----------------------------
def normalize_value(v):
    """
    Convert Cassandra/Python complex types into Parquet-friendly types.
    """

    # UUID → string
    if hasattr(v, "hex"):
        return str(v)

    # datetime / date → ISO string
    if isinstance(v, (datetime, date)):
        return v.isoformat()

    # Cassandra Date or other custom types → fallback to string
    if "Date" in str(type(v)):
        return str(v)

    return v


def normalize_row(row: dict) -> dict:
    """
    Normalize all values in a row.
    """
    return {k: normalize_value(v) for k, v in row.items()}


# -----------------------------
# Cassandra fetch generator
# -----------------------------
def fetch_in_chunks(session, query, fetch_size=400):
    """
    Generator to fetch Cassandra rows using paging.
    """
    statement = session.prepare(query)
    statement.fetch_size = fetch_size

    result = session.execute(statement)

    for row in result:
        yield dict(row._asdict())


# -----------------------------
# Export function
# -----------------------------
def export_to_parquet():

    conn = CassandraConnection()
    conn.connect()

    session = conn.session
    session.set_keyspace("arxiv")

    print("Connected to Cassandra cluster")
    print("Starting export from Cassandra...")

    chunk = []
    file_index = 0
    total_rows = 0

    for row in fetch_in_chunks(session, "SELECT * FROM papers_raw"):

        # Normalize row BEFORE storing
        row = normalize_row(row)

        chunk.append(row)
        total_rows += 1

        if len(chunk) >= CHUNK_SIZE:

            df = pd.DataFrame(chunk)

            file_name = f"{OUTPUT_DIR}/papers_raw_part_{file_index}.parquet"
            df.to_parquet(file_name, index=False)

            print(f"Saved {file_name} with {len(chunk)} rows")

            chunk = []
            file_index += 1

    # Write remaining rows
    if chunk:
        chunk = [normalize_row(r) for r in chunk]

        df = pd.DataFrame(chunk)
        file_name = f"{OUTPUT_DIR}/papers_raw_part_{file_index}.parquet"
        df.to_parquet(file_name, index=False)

        print(f"Saved {file_name} with {len(chunk)} rows")

    print(f"Export completed. Total rows exported: {total_rows}")

    conn.disconnect()


# -----------------------------
# Entry point
# -----------------------------
if __name__ == "__main__":
    export_to_parquet()