FROM python:3.9-slim
RUN apt-get update && apt-get install -y default-jdk && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.4.1
WORKDIR /app
COPY tips.csv /app/tips.csv
COPY spark_tips.py /app/spark_tips.py
CMD ["python", "spark_tips.py"]
