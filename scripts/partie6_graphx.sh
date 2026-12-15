#!/bin/sh
# Lance le traitement GraphX (Scala) avec le spark-shell embarqué par PySpark 3.5.6
# (Scala 2.12), sur le même cluster et avec la même configuration S3A que les scripts Python.
#
#   docker exec -w /home/jovyan/work pedali-jupyter sh scripts/partie6_graphx.sh
#
# Prérequis : partie6_graphframes.py a exporté lake/gold/graph_analysis/graphx_input/.
SPARK_BIN=/usr/local/lib/python3.8/site-packages/pyspark/bin
JARS=/opt/jars/hadoop-aws-3.3.4.jar,/opt/jars/aws-java-sdk-bundle-1.12.262.jar

exec "$SPARK_BIN/spark-shell" \
  --master spark://spark-master:7077 \
  --name Pedali-Partie6-GraphX \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=4 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.endpoint=${S3_ENDPOINT:-http://minio:9000} \
  --conf spark.hadoop.fs.s3a.access.key=${AWS_ACCESS_KEY_ID:-pedaliadmin} \
  --conf spark.hadoop.fs.s3a.secret.key=${AWS_SECRET_ACCESS_KEY:-Pedali2026Secure} \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  --jars "$JARS" \
  -i scripts/partie6_graphx.scala
