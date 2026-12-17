FROM apache/spark:3.5.10-scala2.12-java11-python3-r-ubuntu

USER root

RUN pip install --no-cache-dir pyspark

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

WORKDIR /app

EXPOSE 4040 8080

CMD ["tail", "-f", "/dev/null"]