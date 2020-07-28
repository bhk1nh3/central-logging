#!/bin/bash

#only applicable after a couple of files are in place

#per data nodes
cmfiles=$(ls cm_results_*.txt 2>/dev/null)
if [ -n "$cmfiles" ] ; then
  grep -R "Failed to get minimum memory reservation" $cmfiles | sed "s/.*on daemon//g" | sed "s/:22000.*//g" | sort | uniq -c
  echo
else
  echo -e "Seems like no cm_results files per day are in place yet.\n"
fi
#per day
anareport=$(ls analysis_report_*.txt 2>/dev/null)
if [ -n "$anareport" ] ; then
  grep -i "memory" $anareport
  echo
else
  echo -e "Seems like no analysis_report files per day are in place yet.\n"
fi

