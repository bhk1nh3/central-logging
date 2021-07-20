#!/bin/bash

# The purpose of this script is to list all the yarn running applications based on application name and then,
# loop through the list in order to store the logs of each of them into
# a directory where Filebeat will then forward to logstash

# Determine the directory containing this script
if [[ -n $BASH_VERSION ]]; then
    _SHELL="bash"
else
    echo "Only bash is supported (found $SHELL)"
    return 1
fi
_SCRIPT_LOCATION="${BASH_SOURCE-$0}"
ROOT_DIR=$(cd -P -- "$(dirname -- "$_SCRIPT_LOCATION")" && pwd -P)

# Define global variables
GLOBAL_SLEEP_TIME=10
YARNLOGS_OUTPUT="/net/si0vmc3823/fs0/yarnlogs_exporter/yarnlogs"
FILE="$ROOT_DIR/running_applications.txt"

# monitoring_apps contains all the application names given the monitor_app_name.txt
SMT="proc.main.smt.application"
monitoring_apps="${SMT}"

IFS=$'\n' read -d '' -r -a monitor_app_list < monitor_app_name.txt

for i in "${monitor_app_list[@]}"
do
monitoring_apps+="\|${i}"
done

echo $monitoring_apps


function check_is_running () {
    # give absolute path here
    pidfile="${ROOT_DIR}/my_pid_file"
    if [ -f "$pidfile" ] && kill -0 `cat $pidfile` 2>/dev/null; then
      echo still running
      exit 1
    fi
    echo $$ > $pidfile
}


function running_applications () {
    list_running=$(yarn application -list -appStates RUNNING | grep ${monitoring_apps} | awk '{print $1}')
    list_running_array=( $list_running )

    # Loop through the list of RUNNING applications and get the logs of each of them
    # (Starting from third element in the array because the first two are titles)

    for app in "${list_running_array[@]}"
    do
      yarn logs -applicationId $app -out "${YARNLOGS_OUTPUT}" || echo "Error when trying to fetch logs for $app"
      echo "$app" >> running_applications.txt
    done
    }

function finished_applications () {
    list_running=$(yarn application -list -appStates RUNNING | grep ${monitoring_apps} | awk '{print $1}')
    list_running_array=( $list_running )

    while read previously_runnning_app; do

      if [[ "${list_running_array[@]}" =~ "$previously_runnning_app" ]]
        then echo "$previously_runnning_app present in the current running apps list"
      else
        echo "$previously_runnning_app not present in the current running apps list"
        yarn logs -applicationId $previously_runnning_app -out "${YARNLOGS_OUTPUT}" || echo "Error when trying to fetch logs for $previously_runnning_app"
      fi

    done <previously_running_applications.txt
    }

function main () {
    check_is_running
    while :
    do
      running_applications
      finished_applications
      if test -f "$FILE"; then
          rm -rf previously_running_applications.txt
          mv running_applications.txt previously_running_applications.txt
      fi
      echo "Press [CTRL+C] to stop.."
      sleep $GLOBAL_SLEEP_TIME
    done

}

main