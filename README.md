docker run -d --name cassandra ^  -p 9042:9042 ^  -v "C:full path\research papers api\casandra:/scripts" ^  cassandra:5.0


docker exec -it cassandra bash

cqlsh

SOURCE '/scripts/schema.cql';


#py -3.11 -m venv venv
#venv\Scripts\activate
#pip install -r requirements.txt
#python -m scripts.export_to_parquet
#/Volumes/workspace/arxiv/arxiv/papers_raw_part_0.parquet
#cqlsh> use arxiv;
#cqlsh:arxiv> SELECT batch_id, arxiv_id, title
#       ... FROM papers_raw
#        ... LIMIT 5;