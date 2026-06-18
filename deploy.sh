#!/bin/bash

# Set the stack name
STACK_NAME="first-data-pipeline"

# Set the region
REGION="us-east-1"

# Specify the CloudFormation template file path
TEMPLATE_FILE="src/serverless.yaml"

# Define parameters (customize these as needed)
KEY_PAIR_NAME="my-key-pair" # Change this to your actual key pair name

# Paths to the dataset file and ETL job script
DATASET_FILE1="dataset/Grocery_Inventory_and_Sales_Dataset.csv"
DATASET_FILE2="dataset/avocado_dataset.json"
DATASET_FILE3="dataset/housing_dataset.avro"
DATASET_FILE4="dataset/Agriculture_soyabean.parquet"
ETL_SCRIPT1="etl_script/etl_script1.py"
ETL_SCRIPT2="etl_script/etl_script2.py"
ETL_SCRIPT3="etl_script/etl_script3.py"
ETL_SCRIPT4="etl_script/etl_script4.py"

# Check if AWS CLI is installed
if ! command -v aws &> /dev/null
then
    echo "AWS CLI is not installed or not in PATH. Please install AWS CLI and configure credentials."
    exit 1
fi

# Run the AWS CLI command to create the stack
echo "Deploying CloudFormation stack for building the serverless data pipeline: $STACK_NAME..."

aws cloudformation create-stack --stack-name "$STACK_NAME" \
  --template-body "file://$TEMPLATE_FILE" \
  --region "$REGION" \
  --capabilities CAPABILITY_NAMED_IAM

# Check if stack creation command was successful
if [ $? -ne 0 ]; then
    echo "Failed to initiate CloudFormation stack creation. Please check your template and parameters."
    exit 1
fi

# Optionally, wait for the stack to be created
echo "Waiting for stack creation to complete..."

aws cloudformation wait stack-create-complete --stack-name "$STACK_NAME" --region "$REGION"

# Check if the stack creation completed successfully
if [ $? -ne 0 ]; then
    echo "Stack creation failed or timed out. Check CloudFormation logs for more details."
    exit 1
else
    echo "Stack $STACK_NAME has been created successfully."
fi

# Get the name of the input S3 bucket from the stack outputs
S3_INPUT_BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='S3InputBucketName'].OutputValue" --output text)

# Upload the dataset files to the input S3 bucket(all 4 dataset files)
echo "Uploading dataset file to S3 bucket: $S3_INPUT_BUCKET..."
aws s3 cp "$DATASET_FILE1" "s3://$S3_INPUT_BUCKET/"
aws s3 cp "$DATASET_FILE2" "s3://$S3_INPUT_BUCKET/"
aws s3 cp "$DATASET_FILE3" "s3://$S3_INPUT_BUCKET/"
aws s3 cp "$DATASET_FILE4" "s3://$S3_INPUT_BUCKET/"

# Upload the ETL job script to the input S3 bucket
echo "Uploading ETL job script to S3 bucket: $S3_INPUT_BUCKET..."
aws s3 cp "$ETL_SCRIPT1" "s3://$S3_INPUT_BUCKET/scripts/"
aws s3 cp "$ETL_SCRIPT2" "s3://$S3_INPUT_BUCKET/scripts/"
aws s3 cp "$ETL_SCRIPT3" "s3://$S3_INPUT_BUCKET/scripts/"
aws s3 cp "$ETL_SCRIPT4" "s3://$S3_INPUT_BUCKET/scripts/"

# Check if the uploads were successful
if [ $? -ne 0 ]; then
    echo "Failed to upload files to S3 bucket. Please check the file paths and S3 bucket permissions."
    exit 1
else
    echo "Files uploaded successfully to S3 bucket: $S3_INPUT_BUCKET"
fi

# Run the Glue Crawler
echo "Running Glue Crawler: lab5-crawler..."
aws glue start-crawler --name lab5-crawler

# Wait for the crawler to complete
#echo "Waiting for Glue Crawler to complete..."
#aws glue wait crawler-running --name lab5-crawler
#aws glue wait crawler-stopped --name lab5-crawler

# Trigger the Glue Workflow
echo "Triggering Glue Workflow: lab5-workflow..."
WORKFLOW_RUN_ID=$(aws glue start-workflow-run --name lab5-workflow --query 'RunId' --output text)

# Wait for the workflow to complete
#echo "Waiting for Glue Workflow to complete..."
#aws glue get-workflow-run --name lab5-workflow --run-id $WORKFLOW_RUN_ID --query 'Run.Status' --output text

# Add a wait time before running the Athena query (e.g., 60 seconds)
echo "Waiting for 120 seconds to ensure the workflow completes..."
sleep 240

#Query validation - Testing the ETL job output in Athena
# Run a query in Athena

#Query to validate the ETL job output1
QUERY_ID=$(aws athena start-query-execution \
  --query-string "SELECT * FROM lab5db.out_etl_job1 LIMIT 10;" \
  --query-execution-context Database=lab5db \
  --result-configuration OutputLocation=s3://s3lab5out-anvitha/query-results/ \
  --query 'QueryExecutionId' \
  --output text)

# Wait for the query to complete
#echo "Waiting for Athena query to complete..."
#aws athena wait query-execution-complete --query-execution-id $QUERY_ID

# Get query results
aws athena get-query-results --query-execution-id $QUERY_ID

# Validate the results (example: check if the query returned any rows)
#Getting the row count from Athena query results
ROW_COUNT=$(aws athena get-query-results --query-execution-id $QUERY_ID --query 'ResultSet.Rows[].Data' --output text | wc -l)
#Checking if Athena returned any data
if [ $ROW_COUNT -gt 1 ]; then
  echo "Query returned results from the table created by etl job1. Validation successful."
else
  echo "Query returned no results - etl job1. Validation failed."
  exit 1
fi

#Query to validate the ETL job output2
QUERY_ID=$(aws athena start-query-execution \
  --query-string "SELECT * FROM lab5db.out_etl_job2 LIMIT 10;" \
  --query-execution-context Database=lab5db \
  --result-configuration OutputLocation=s3://s3lab5out-anvitha/query-results/ \
  --query 'QueryExecutionId' \
  --output text)

#Get query results
aws athena get-query-results --query-execution-id $QUERY_ID

# Validate the results (example: check if the query returned any rows)
#Getting the row count from Athena query results
ROW_COUNT=$(aws athena get-query-results --query-execution-id $QUERY_ID --query 'ResultSet.Rows[].Data' --output text | wc -l)
#Checking if Athena returned any data   
if [ $ROW_COUNT -gt 1 ]; then
  echo "Query returned results from the table created by etl job2. Validation successful."
else
  echo "Query returned no results - etl job2. Validation failed."
  exit 1
fi

#Query to validate the ETL job output3
QUERY_ID=$(aws athena start-query-execution \
  --query-string "SELECT * FROM lab5db.out_etl_job3 LIMIT 10;" \
  --query-execution-context Database=lab5db \
  --result-configuration OutputLocation=s3://s3lab5out-anvitha/query-results/ \
  --query 'QueryExecutionId' \
  --output text)

#Get query results
aws athena get-query-results --query-execution-id $QUERY_ID

# Validate the results (example: check if the query returned any rows)
#Getting the row count from Athena query results
ROW_COUNT=$(aws athena get-query-results --query-execution-id $QUERY_ID --query 'ResultSet.Rows[].Data' --output text | wc -l)
#Checking if Athena returned any data   
if [ $ROW_COUNT -gt 1 ]; then
  echo "Query returned results from the table created by etl job3. Validation successful."
else
  echo "Query returned no results - etl job3. Validation failed."
  exit 1
fi

#Query to validate the ETL job output4
QUERY_ID=$(aws athena start-query-execution \
  --query-string "SELECT * FROM lab5db.out_etl_job4 LIMIT 10;" \
  --query-execution-context Database=lab5db \
  --result-configuration OutputLocation=s3://s3lab5out-anvitha/query-results/ \
  --query 'QueryExecutionId' \
  --output text)

#Get query results
aws athena get-query-results --query-execution-id $QUERY_ID

# Validate the results (example: check if the query returned any rows)
#Getting the row count from Athena query results
ROW_COUNT=$(aws athena get-query-results --query-execution-id $QUERY_ID --query 'ResultSet.Rows[].Data' --output text | wc -l)
#Checking if Athena returned any data   
if [ $ROW_COUNT -gt 1 ]; then
  echo "Query returned results from the table created by etl job4. Validation successful."
else
  echo "Query returned no results - etl job4. Validation failed."
  exit 1
fi

#print success message
echo "ETL job output validation successful."