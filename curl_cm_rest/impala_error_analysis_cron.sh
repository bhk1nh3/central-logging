#!/bin/bash

numprocs=$( pgrep -f ${0##*/} | wc -w )
if [ $numprocs -gt 3 ] ; then
  exit
fi

./impala_report_for_today.sh > analysis_report_$(date -I).txt
