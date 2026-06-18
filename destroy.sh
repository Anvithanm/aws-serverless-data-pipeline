#!/bin/bash

# Set the stack name
STACK_NAME="first-data-pipeline"  # Replace with your actual stack name

# Set the region
REGION="us-east-1"  # Replace with your desired AWS region

# Get the names of the S3 buckets from the stack outputs
S3_INPUT_BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='S3InputBucketName'].OutputValue" --output text)
S3_OUTPUT_BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='S3OutputBucketName'].OutputValue" --output text)

# Get the name of the Glue database from the stack outputs
GLUE_DATABASE=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='GlueDatabaseName'].OutputValue" --output text)

# Delete the S3 buckets (if they are not retained)
echo "Deleting S3 buckets..."
if [ -n "$S3_INPUT_BUCKET" ]; then
  echo "Emptying and deleting input S3 bucket: $S3_INPUT_BUCKET..."
  aws s3 rm "s3://$S3_INPUT_BUCKET" --recursive
  aws s3 rb "s3://$S3_INPUT_BUCKET" --force
fi

if [ -n "$S3_OUTPUT_BUCKET" ]; then
  echo "Emptying and deleting output S3 bucket: $S3_OUTPUT_BUCKET..."
  aws s3 rm "s3://$S3_OUTPUT_BUCKET" --recursive
  aws s3 rb "s3://$S3_OUTPUT_BUCKET" --force
fi

# Check if S3 bucket deletion was successful
if [ $? -ne 0 ]; then
    echo "Failed to delete S3 buckets. Please check the bucket names and permissions."
    exit 1
else
    echo "S3 buckets deleted successfully."
fi

# Delete the CloudFormation stack
echo "Deleting CloudFormation stack: $STACK_NAME..."
aws cloudformation delete-stack --stack-name "$STACK_NAME" --region "$REGION"

# Wait for the stack to be deleted
echo "Waiting for stack deletion to complete..."
aws cloudformation wait stack-delete-complete --stack-name "$STACK_NAME" --region "$REGION"

# Check if stack deletion was successful
if [ $? -ne 0 ]; then
    echo "Stack deletion failed or timed out. Check CloudFormation logs for more details."
    exit 1
else
    echo "Stack $STACK_NAME has been deleted successfully."
fi

# Delete the Glue database (if it is not managed by CloudFormation)
#echo "Deleting Glue database: $GLUE_DATABASE..."
#aws glue delete-database --name "$GLUE_DATABASE" --region "$REGION"

# Check if Glue database deletion was successful
if [ $? -ne 0 ]; then
    echo "Failed to delete Glue database. Please check the database name and permissions."
    exit 1
else
    echo "Glue database deleted successfully."
fi

echo "Cleanup completed."