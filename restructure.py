from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Start Spark
spark = SparkSession.builder.appName("JobPostingsRestructure").getOrCreate()

# Load raw dataset
df = spark.read.option("header","true") \
    .option("inferSchema","true") \
    .option("multiLine","true") \
    .option("escape","\"") \
    .csv("data/lightcast_job_postings.csv")

# -------------------------
# Table 1: Job_Postings
# -------------------------
job_postings = (
    df.select(
        F.col("ID").alias("ID"),
        F.col("TITLE_RAW").alias("TITLE_RAW"),
        F.col("TITLE_CLEAN").alias("TITLE_CLEAN"),
        F.col("POSTED").alias("POSTED"),
        F.col("EXPIRED").alias("EXPIRED"),
        F.col("SALARY_FROM").cast("int").alias("SALARY_FROM"),
        F.col("SALARY_TO").cast("int").alias("SALARY_TO"),
        F.col("MIN_YEARS_EXPERIENCE").cast("int").alias("MIN_YEARS_EXPERIENCE"),
        F.col("MAX_YEARS_EXPERIENCE").cast("int").alias("MAX_YEARS_EXPERIENCE"),
        F.col("SKILLS").alias("SKILLS"),
        F.col("SPECIALIZED_SKILLS").alias("SPECIALIZED_SKILLS"),
        F.col("SOFTWARE_SKILLS").alias("SOFTWARE_SKILLS"),
        F.col("EMPLOYMENT_TYPE").cast("int").alias("EMPLOYMENT_TYPE"),
        F.col("COMPANY").cast("int").alias("COMPANY_ID")
    )
)

# Show results
job_postings.printSchema()
job_postings.show(5, truncate=False)

# Save table
job_postings.write.mode("overwrite").csv("_output/job_postings")

print("Job_Postings table created.")

# -------------------------
# Table 2: Company
# -------------------------
company = (
    df.select(
        F.col("COMPANY").cast("int").alias("COMPANY_ID"),
        F.col("COMPANY_NAME").alias("COMPANY_NAME"),
        F.col("COMPANY_RAW").alias("COMPANY_RAW"),
        F.col("COMPANY_IS_STAFFING").cast("boolean").alias("COMPANY_IS_STAFFING"),
    )
    .dropDuplicates(["COMPANY_ID"])
)

company.printSchema()
company.show(5, truncate=False)

# Save table
company.write.mode("overwrite").csv("_output/company")

print("Company table created.")

# -------------------------
# Table 3: Job_Location
# -------------------------
job_location = (
    df.select(
        F.col("ID").cast("string").alias("ID"),
        F.col("CITY_NAME").alias("CITY"),
        F.col("STATE_NAME").alias("STATE"),
        F.col("COUNTY_NAME").alias("COUNTY"),
        F.col("LOCATION").alias("LOCATION")
    )
)
job_location.printSchema()
job_location.show(5, truncate=False)

#Save table
job_location.write.mode("overwrite").csv("_output/job_location")

print("Job_Location table created.")

# -------------------------
# Table 4: SOC_Details
# -------------------------
soc_details = (
    df.select(
    F.col("ID").cast("string").alias("ID"),
    F.col("SOC_2").alias("SOC_2"),
    F.col("SOC_2_NAME").alias("SOC_2_NAME"),
    F.col("SOC_3").alias("SOC_3"),
    F.col("SOC_3_NAME").alias("SOC_3_NAME"),
    F.col("SOC_4").alias("SOC_4"),
    F.col("SOC_4_NAME").alias("SOC_4_NAME"),
    F.col("SOC_5").alias("SOC_5"),
    F.col("SOC_5_NAME").alias("SOC_5_NAME"),
             )
)
soc_details.printSchema()
soc_details.show(5, truncate=False)

soc_details.write.mode("overwrite").csv("_output/soc_details")
print("SOC_Details table created.")

# -------------------------
# Table 5: LOT_Details
# -------------------------
lot_details = (
    df.select(
        F.col("ID").cast("string").alias("ID"),
        F.col("LOT_CAREER_AREA").cast("int").alias("LOT_CAREER_AREA"),
        F.col("LOT_CAREER_AREA_NAME").alias("LOT_CAREER_AREA_NAME"),
        F.col("LOT_OCCUPATION").cast("int").alias("LOT_OCCUPATION"),
        F.col("LOT_OCCUPATION_NAME").alias("LOT_OCCUPATION_NAME"),
        F.col("LOT_SPECIALIZED_OCCUPATION").cast("int").alias("LOT_SPECIALIZED_OCCUPATION"),
        F.col("LOT_SPECIALIZED_OCCUPATION_NAME").alias("LOT_SPECIALIZED_OCCUPATION_NAME"),
    )
)

lot_details.show(5, truncate=False)
lot_details.write.mode("overwrite").csv("_output/lot_details")
print("LOT_Details table created.")

# -------------------------
# Table 6: NAICS_Details
# -------------------------
naics_details = (
    df.select(
        F.col("ID").cast("string").alias("ID"),
        F.col("NAICS2").cast("int").alias("NAICS2"),
        F.col("NAICS2_NAME").alias("NAICS2_NAME"),
        F.col("NAICS3").cast("int").alias("NAICS3"),
        F.col("NAICS3_NAME").alias("NAICS3_NAME"),
        F.col("NAICS4").cast("int").alias("NAICS4"),
        F.col("NAICS4_NAME").alias("NAICS4_NAME"),
        F.col("NAICS5").cast("int").alias("NAICS5"),
        F.col("NAICS5_NAME").alias("NAICS5_NAME"),
        F.col("NAICS6").cast("int").alias("NAICS6"),
        F.col("NAICS6_NAME").alias("NAICS6_NAME"),
    )
)

naics_details.show(5, truncate=False)
naics_details.write.mode("overwrite").csv("_output/naics_details")
print("NAICS_Details table created.")
