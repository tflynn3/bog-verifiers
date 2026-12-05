"""Isolate DuckDB memory and persistent httpfs connections from the verifier."""

import json
import os
import sys
from pathlib import Path

sys.path.append("/verifier/duckdb")
import duckdb

if duckdb.__version__ != "1.4.3":
    raise RuntimeError(f"DuckDB 1.4.3 required, found {duckdb.__version__}")
connection = duckdb.connect(config={"memory_limit": "280MB", "threads": "4", "TimeZone": "UTC"})


def literal(text):
    return "'" + str(text).replace("'", "''") + "'"


def prepare(source, directory):
    connection.execute("SET threads=1")
    connection.execute(f"SET temp_directory={literal(Path(directory) / 'spill')}")
    path = literal(source)
    password = r"(Accepted|Failed) password for (\S+) from ((?:[0-9]+\.){3}[0-9]+) port [0-9]+ ssh2"
    expression = literal(password)
    connection.execute(f"""
        CREATE TABLE original AS
        SELECT row_number() OVER () AS idx, ts::TIMESTAMPTZ AS ts,line,
          CASE WHEN regexp_matches(line,{expression}) THEN 3002
               WHEN starts_with(line,'type=USER_CMD ') THEN 1007
               WHEN starts_with(line,'type=ADD_USER ') THEN 3001 END AS class_uid,
          coalesce(nullif(regexp_extract(line,{expression},2),''),
                   nullif(regexp_extract(line,' acct=([^ ]+)',1),'')) AS user_name,
          CASE WHEN contains(line,'Accepted password for ') OR contains(line,' res=success') THEN 1
               WHEN contains(line,'Failed password for ') THEN 2 END AS status_id,
          regexp_extract(line,'cmd="([^"]+)"',1) AS cmd,
          regexp_extract(line,' auid=([0-9]+)',1) AS actor_uid,
          regexp_extract(line,' id=([0-9]+)',1) AS user_uid,
          CASE WHEN starts_with(line,'type=ADD_USER ') THEN 1 END AS activity_id
        FROM read_json({path}, format='newline_delimited', columns={{ts:'VARCHAR',line:'VARCHAR'}})
    """)
    days = connection.execute("SELECT DISTINCT ts::DATE FROM original").fetchall()
    for day, in days:
        connection.execute(f"COPY (SELECT * FROM original WHERE ts::DATE={literal(day)}::DATE ORDER BY ts,idx) "
                           f"TO {literal(Path(directory) / (str(day) + '.parquet'))} "
                           "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384)")


def serve(port):
    extension = os.environ.get("SLIPWAY_PARAM_BOG84_HTTPFS", "/verifier/httpfs.duckdb_extension")
    connection.execute("LOAD " + literal(extension))
    for setting in ("enable_object_cache=false", "enable_http_metadata_cache=false",
                    "enable_external_file_cache=false"):
        connection.execute("SET " + setting)
    connection.execute(f"""CREATE SECRET (TYPE s3, KEY_ID 'arch84', SECRET 'arch84-secret',
                       REGION 'us-east-1', URL_STYLE 'path', USE_SSL false, ENDPOINT '127.0.0.1:{int(port)}')""")
    print("true", flush=True)
    for line in sys.stdin:
        print(json.dumps(connection.execute(json.loads(line)).fetchall()), flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "prepare":
        prepare(*sys.argv[2:])
    else:
        serve(sys.argv[2])
