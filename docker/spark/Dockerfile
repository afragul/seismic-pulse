# Spark 4.0.1 + PySpark; transformWithStateInPandas için pandas, pyarrow ve protobuf gerekir.
FROM apache/spark:4.0.1-python3
USER root
RUN pip install --no-cache-dir "pandas>=2.2" "pyarrow>=15" "numpy<3" "protobuf>=5.28" "scipy>=1.13" fastavro confluent-kafka \
 && mkdir -p /home/spark/.ivy2 && chown -R spark:spark /home/spark
# Kafka ve Avro bağlayıcılarını imaja gömer: her çalıştırmada internetten inmesin.
USER spark
ENV HOME=/home/spark
RUN /opt/spark/bin/spark-submit --packages \
      org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1 \
      --conf spark.jars.ivy=/home/spark/.ivy2 --version 2>&1 | tail -1 || true
WORKDIR /work
