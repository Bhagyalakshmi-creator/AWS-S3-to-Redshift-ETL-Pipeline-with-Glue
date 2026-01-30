import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ['sales-etl-job'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['sales-etl-job'], args)

datasource = glueContext.create_dynamic_frame.from_catalog(
    database="sales_glue_db",
    table_name="raw_raw_data_bhj"
)
mapped = ApplyMapping.apply(
    frame=datasource,
    mappings=[
        ("transaction_id", "string", "transaction_id", "string"),
        ("date", "string", "date", "date"),
        ("product_category", "string", "product_category", "string"),
        ("product_name", "string", "product_name", "string"),
        ("units_sold", "int", "units_sold", "int"),
        ("units_price", "double", "units_price", "double"),
        ("total_revenue", "double", "total_revenue", "double"),
        ("region", "string", "region", "string"),
        ("payment_method", "string", "payment_method", "string")
    ]
)
# Convert numeric columns safely using toDF() and cast
df = datasource.toDF()
df = df.withColumn("units_sold", df["units_sold"].cast(IntegerType())) \
       .withColumn("units_price", df["units_price"].cast(DoubleType())) \
       .withColumn("total_revenue", df["total_revenue"].cast(DoubleType()))
# Write Parquet output for Athena
glueContext.write_dynamic_frame.from_options(
    frame=mapped,
    connection_type="s3",
    connection_options={
        "path": "s3://raw-data-bhj/output/"
    },
    format="parquet"
)
job.commit()
