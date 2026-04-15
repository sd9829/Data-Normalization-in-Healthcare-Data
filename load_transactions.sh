#!/bin/bash

# MongoDB connection details
DB_NAME="candy_store_34"
MONGO_URI="mongodb://localhost:27017"

# Array of files to process
FILES=(
    "data/dataset_34/transactions_20240201.json"
    "data/dataset_34/transactions_20240202.json"
    "data/dataset_34/transactions_20240203.json"
    "data/dataset_34/transactions_20240204.json"
    "data/dataset_34/transactions_20240205.json"
    "data/dataset_34/transactions_20240206.json"
    "data/dataset_34/transactions_20240207.json"
    "data/dataset_34/transactions_20240208.json"
    "data/dataset_34/transactions_20240209.json"
    "data/dataset_34/transactions_20240210.json"
)

# Loop through each file and import it
for file in "${FILES[@]}"; do
    # Extract date from filename (YYYYMMDD format)
    date=$(basename "$file" .json | cut -d'_' -f2)
    collection="transactions_$date"
    
    echo "Loading $file into collection $collection..."
    
    # Import the file into MongoDB
    mongoimport --uri "$MONGO_URI" \
                --db "$DB_NAME" \
                --collection "$collection" \
                --file "$file" \
                --jsonArray
done

echo "Data import complete!" 