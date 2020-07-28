CMRESULTS="${1:-cm_results_$(date -I).txt}"

if [ -z "$1" ] ; then
  ./curl_for_impala_errors.sh RTP2 > $CMRESULTS
fi
sum=0
while read line ; do
  num=$( grep "$( echo $line |  sed 's/+/*/g')" $CMRESULTS | wc -l )
  if [ $num -ne 0 ] ; then
#    echo $line | sed 's/+/*/g'
    echo "$num $(echo $line | sed 's/+/*/g')"
    sum=$((sum+num))
    echo
  fi
done < error_reasons.txt
echo -e "\n$sum is the total number of error messages. \n"
echo "not catched:"

errstring=""
while read errline ; do
  if [ -z "$errstring" ] ; then
    errstring=$errline
  else
    errstring="${errstring}\\|${errline}"
  fi
done < error_reasons.txt

grep query_status $CMRESULTS | grep -v "$(echo $errstring | sed 's/+/*/g')"
