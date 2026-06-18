import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as SqlFuncs
from awsglue.dynamicframe import DynamicFrame

# Initialize Glue context
args = getResolvedOptions(sys.argv, ["JOB_NAME", "database", "table", "output_path"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Get job arguments
database = args["database"]
table = args["table"]
output_path = args["output_path"]

# Load data from Glue Data Catalog
#dataset/housing_dataset.avro
datasource = glueContext.create_dynamic_frame.from_catalog(database="lab5db", table_name="in_housing_dataset_avro", transformation_ctx="datasource")

# Convert DynamicFrame to Spark DataFrame for easier transformations
df = datasource.toDF()

# Perform transformations
# Group by 'Category' and aggregate the required columns
aggregated_df = df.groupBy("ocean_proximity").agg(
    SqlFuncs.avg("housing_median_age").alias("Average_Housing_Median_Age"),
    SqlFuncs.avg("population").alias("Average_Population"),
    SqlFuncs.avg("median_income").alias("Average_Median_Income"),
    SqlFuncs.avg("median_house_value").alias("Average_Median_House_Value")
)

# Convert back to DynamicFrame
transformed_data = DynamicFrame.fromDF(aggregated_df, glueContext, "transformed_data")

# Write output to S3 in Parquet format
glueContext.write_dynamic_frame.from_options(
    frame=transformed_data,
    connection_type="s3",
    connection_options={"path": output_path},
    format="glueparquet",
    format_options={"compression": "snappy"},
    transformation_ctx="write_output"
)

# Create a Glue table for Athena
sink = glueContext.getSink(
    connection_type="s3",
    path=output_path,
    enableUpdateCatalog=True,
    transformation_ctx="write_output"
)
sink.setCatalogInfo(catalogDatabase=database, catalogTableName="out_etl_job3")
sink.setFormat("glueparquet", compression="snappy")
sink.writeFrame(transformed_data)

# Commit job
job.commit()