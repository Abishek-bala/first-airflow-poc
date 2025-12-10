import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from datetime import datetime

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

today = datetime.today().date()

def write_to_s3(dyf, dyf_type):
    """Write a DynamicFrame safely to S3."""
    try:
        glueContext.write_dynamic_frame.from_options(
            frame=dyf,
            connection_type="s3",
            connection_options={"path": f"s3://glue-bookmark-poc-ab/{dyf_type}/{today}"},
            format="parquet",
            transformation_ctx=f"{dyf_type}_target"
        )
        print(f"{dyf_type} written successfully")
    except Exception as e:
        print(f"write_to_s3 failed for {dyf_type}: {e}")
 

job.commit()
