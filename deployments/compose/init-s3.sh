#!/bin/sh
set -eu

bucket=blob-flow-original
awslocal s3api create-bucket --bucket "$bucket"
awslocal s3api put-bucket-lifecycle-configuration --bucket "$bucket" --lifecycle-configuration '{
  "Rules": [{
    "ID": "abort-incomplete",
    "Status": "Enabled",
    "Filter": {},
    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 3}
  }]
}'
awslocal s3api put-bucket-versioning --bucket "$bucket" --versioning-configuration Status=Enabled
awslocal s3api create-bucket --bucket blob-flow-delivery
awslocal s3api put-bucket-versioning --bucket blob-flow-delivery --versioning-configuration Status=Enabled
