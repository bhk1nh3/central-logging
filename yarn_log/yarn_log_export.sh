#!/bin/bash

# The purpose of this script is to list all the yarn running applications and then,
# loop through the list in order to store the logs of each of the applications into
# a directory where Filebeat will then forward them to elasticsearch


# List the RUNNING applications:

list_running=$(yarn application -list -appStates RUNNING | awk '{print $1}')
path="/local/home/rbadmin_app2/yarnlogs"
list_running_array=( $list_running )

# echo ""
# echo "The path for the output logs is: $path"
# echo ""
# echo "Currently running apps: $list_running"
# echo ""

# Loop through the list of RUNNING applications and get the logs of each of them
# (Starting from third element in the array because the first two are titles)

for app in "${list_running_array[@]:2}"
do

        yarn logs -applicationId $app -out $path

done