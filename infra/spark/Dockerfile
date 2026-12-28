FROM spark:3.5.8-scala2.12-java17-python3-ubuntu AS spark-local

USER root
RUN install -d -o spark -g root /var/lib/minibank/lake
ADD --chmod=0644 https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar /opt/spark/jars/
# Spark supplies PySpark and the Delta JARs. Install just the Python bindings.
RUN python3 -m pip install --no-cache-dir --no-deps \
    --target "$(python3 -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" delta-spark==3.3.2
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
USER spark

FROM spark-local AS spark-s3

# Hadoop AWS must match the Hadoop client bundled with Spark.
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
