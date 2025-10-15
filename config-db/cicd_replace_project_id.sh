#!/bin/bash

# script to replace variable/placeholder on files $PROJECTID by the correct project
# how to run it
# ./cicd_replace_project_id.sh [PROJECTID]


echo "Replacing PROJECTID placeholder by: $1" # projectid variable

for f in sql/*; do echo ${f}; done;

for file in sql/*; do
    file_replaced=$file"_replaced"
    echo $file_replaced
    sed -e "s/\$PROJECTID/$1/g" $file > "$file_replaced"
    rm $file
    mv $file_replaced $file
done