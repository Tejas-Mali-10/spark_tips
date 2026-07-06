from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

# Initialize a standard SparkSession (Docker handles the worker paths automatically!)
spark = SparkSession.builder \
    .appName("Tips Data Analysis") \
    .getOrCreate()

# a. Load the tips.csv dataset, display schema and first 10 records
# Inside the container, tips.csv will live directly in /app/
raw_df = spark.read.csv("/app/tips.csv", header=True, inferSchema=True)

# Clean column names immediately to make them Parquet-safe (removes spaces)
df = raw_df.withColumnRenamed("Payer Name", "Payer_Name") \
           .withColumnRenamed("CC Number", "CC_Number") \
           .withColumnRenamed("Payment ID", "Payment_ID")

print("\n" + "="*40 + "\n--- Schema of the DataFrame ---\n" + "="*40)
df.printSchema()

print("\n" + "="*40 + "\n--- First 10 Records ---\n" + "="*40)
df.show(10)


# b. Create a new column 'Tip_Percentage' rounded to two decimal places
df_with_pct = df.withColumn("Tip_Percentage", round((col("tip") / col("total_bill")) * 100, 2))

print("\n" + "="*40 + "\n--- DataFrame with Tip_Percentage (First 5 Rows) ---\n" + "="*40)
df_with_pct.show(5)

# c. Register as a temporary SQL view and write Spark SQL queries
df_with_pct.createOrReplaceTempView("tips")

# Query a: Find the average total bill for each day
print("\n" + "="*40 + "\n--- Query A: Average Total Bill for Each Day ---\n" + "="*40)
spark.sql("""
    SELECT day, ROUND(AVG(total_bill), 2) AS avg_total_bill
    FROM tips
    GROUP BY day
""").show()

# Query b: Find the maximum tip given by gender
print("\n" + "="*40 + "\n--- Query B: Maximum Tip Given by Gender ---\n" + "="*40)
spark.sql("""
    SELECT gender, MAX(tip) AS max_tip
    FROM tips
    GROUP BY gender
""").show()

# Query c: Display all records where the tip percentage is greater than 20%
print("\n" + "="*40 + "\n--- Query C: Records with Tip Percentage > 20% ---\n" + "="*40)
spark.sql("""
    SELECT * FROM tips
    WHERE Tip_Percentage > 20
""").show()


# d. Save the final dataframe in Parquet format
# Save it into the container's app space
output_path = "/app/tips_output.parquet"
df_with_pct.write.mode("overwrite").parquet(output_path)

print(f"\n[SUCCESS] Final DataFrame successfully saved to container directory: '{output_path}'")

# Stop the session cleanly
spark.stop()
