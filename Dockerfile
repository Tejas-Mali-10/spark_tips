FROM bitnami/spark:2.4.8
WORKDIR /app
COPY tips.csv /app/tips.csv
COPY spark_tips.py /app/spark_tips.py
CMD ["spark-submit", "spark_tips.py"]
