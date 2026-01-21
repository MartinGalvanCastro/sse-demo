#!/bin/bash

# Wait for LocalStack to be ready
echo "Waiting for LocalStack to be ready..."
sleep 5

# Create SNS topic (using --name instead of --topic-name)
echo "Creating SNS topic..."
awslocal sns create-topic --name alpaca-events

echo "LocalStack initialization complete!"
