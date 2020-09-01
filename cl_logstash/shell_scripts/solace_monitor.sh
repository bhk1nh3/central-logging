#!/bin/bash
####################################################################
#                                                                  #
#    16-08-2019 - ver 1.0 Initial Release                          #
#    by elo3sz                                                     #
#                                                                  #
#    29.11.2019 - ver 1.4 gep3sa                                   #
#    06.03.2020 - ver 1.7 modified by mma5tim                      #
#                                                                  #
#    This script scraps solace instances via SEMP                  #
#                                                                  #
#    Output:                                                       #
#    <<<<hostname>>>>                                              #
#    <<<solace_node_info                                           #
#    FQDN PrimaryHost                                              #
#    <<<solace_status>>>                                           #
#    FQDN ResponseCode                                             #
#    <<<queue_statistics>>>                                        #
#                                                                  #
#    <<<queue_ttl_info>>>                                          #
#    QueueName TTLinfo Owner                                       #
#    <<<topic_statistics>>>                                        #
#                                                                  #
#    <<<topic_ttl_info>>>                                          #
#    TopicName TTLinfo Owner                                       #
#                                                                  #
####################################################################

####################################################################
#For this script to work, you need to install the following tools: #
# curl                                                             #
# jq                                                               #
# xmllint                                                          #
####################################################################

##### https://solace.com/samples/solace-samples-semp/curl/
##### solace developer guide: https://docs.solace.com/API-Developer-Online-Ref-Documentation/swagger-ui/config/index.html

#GENERAL############### BEGIN Solace config ####################################

source "/net/$(hostname)/fs0/cmk_piggyback/config/set_semp_params"

#GENERAL############### END Solace config ######################################
####################### BEGIN Script/Paths variables ###########################

usecase="solace" # <--- enter here your use case
piggypath="/var/lib/check_mk_agent/spool"
piggypath_tmp="/net/$(hostname)/fs0/cmk_piggyback/tmp"

####################### END Script/Paths variables #############################
####################### BEGIN Header for host ##################################

echo "<<<<$SOLACE_HOST>>>>" > $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

####################### END Header for host ####################################
####################### BEGIN solace node info #################################

message_spool_primary_host=$(curl -s ${SOLACE_HOST}:${SOLACE_PORT}/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc><show> <message-spool></message-spool></show></rpc>")
message_spool_primary_host_file=$piggypath_tmp/"message_spool_primary_host_file.xml"

echo $message_spool_primary_host > $message_spool_primary_host_file
operational_status_primary_host=$(xmllint --xpath '//message-spool-info/operational-status/text()' $message_spool_primary_host_file)

#If operational_status_primary_host="AD-Active", CMK=OK, otherwise CMK=CRIT
echo '<<<solace_node_info>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase
echo $SOLACE_HOST $operational_status_primary_host >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

####################### END solace node info #################################

#queues=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/queues?count=500 | jq -r '.data[].queueName')
#topic_endpoints=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/topicEndpoints?count=500 | jq -r '.data[].topicEndpointName')
solace_status=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/about/api | jq -r '.meta.responseCode')

##################### BEGIN SOLACE STATUS #######################

##If solace_status= 200 then ok, otherwise CMK=CRITICAL
echo '<<<solace_status>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase
printf "$SOLACE_HOST $solace_status \n" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

##################### BEGIN SOLACE STATUS #######################



#<<implementation_v1.1
#http://si0vm02909.de.bosch.com:8080/SEMP/v2/config/about/user

#Gathering solace VPN stats https://docs.solace.com/Best-Practices/Gathering-Stats-SEMP.htm
#rates=$(curl http://si0vm02909.de.bosch.com:8080/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc semp-version='soltr/5_5'> <show> <queue> <name>AnP/LineAll/SJI/Json/Extended/Topic</name> <rates></rates> </queue> </show> </rpc>")
#implementation_v1.1

################################## BEGIN QUEUE PART ######################################
current_queue=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/queues?count=1)
following_queue_uri=$( echo ${current_queue} | jq -r '.meta.paging.nextPageUri')

echo '<<<queue_statistics>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

while [[(-n "$following_queue_uri") && ("$following_queue_uri" != "null")]]; do

  current_queue_name=$( echo ${current_queue} | jq -r '.data[].queueName')

  rates_per_queue=$(curl -s ${SOLACE_HOST}:${SOLACE_PORT}/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc semp-version='soltr/5_5'> <show> <queue> <name>${current_queue_name}</name> <rates></rates> </queue> </show> </rpc>")
  details_per_queue=$(curl -s ${SOLACE_HOST}:${SOLACE_PORT}/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc semp-version='soltr/5_5'> <show> <queue> <name>${current_queue_name}</name> <detail></detail> </queue> </show> </rpc>")

  xml_rates_file=$piggypath_tmp/"rates_per_queue.xml"
  xml_details_file=$piggypath_tmp/"details_per_queue.xml"

  echo $rates_per_queue > $xml_rates_file
  echo $details_per_queue > $xml_details_file

  average_ingress_byte_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-ingress-byte-rate-per-minute/text()' $xml_rates_file)
  average_ingress_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-ingress-rate-per-minute/text()' $xml_rates_file)
  average_egress_byte_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-egress-byte-rate-per-minute/text()' $xml_rates_file)
  average_egress_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-egress-rate-per-minute/text()' $xml_rates_file)
  num_messages_spooled=$(xmllint --xpath '//info/num-messages-spooled/text()' $xml_details_file)
  current_spool_usage_in_mb=$(xmllint --xpath '//info/current-spool-usage-in-mb/text()' $xml_details_file)
  #owner=$( echo ${current_queue} | jq -r '.data[].owner')

  printf  "$current_queue_name $average_ingress_byte_rate_per_minute $average_ingress_rate_per_minute $average_egress_byte_rate_per_minute $average_egress_rate_per_minute $num_messages_spooled $current_spool_usage_in_mb \n" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase


  current_queue=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  "$following_queue_uri")
  following_queue_uri=$( echo ${current_queue} | jq -r '.meta.paging.nextPageUri' )

#  printf  "$current_queue_name $average_ingress_byte_rate_per_minute $average_ingress_rate_per_minute $average_egress_byte_rate_per_minute $average_egress_rate_per_minute $total_messages_spooled  $total_bytes_spooled ${owner:-no_owner}\n"  >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

done

current_queue=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/queues?count=1)
following_queue_uri=$( echo ${current_queue} | jq -r '.meta.paging.nextPageUri')

echo '<<<queue_ttl_info>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

while [[(-n "$following_queue_uri") && ("$following_queue_uri" != "null")]]; do
#while [[ -n "$following_queue_uri" ]]; do

     current_queue_name=$( echo ${current_queue} | jq -r '.data[].queueName')
     respect_ttl_enabled=$( echo ${current_queue} | jq -r '.data[].respectTtlEnabled')
     owner=$(echo ${current_queue} | jq -r '.data[].owner')

     #discard the queues which contain "BridgeQueueTo"
     if ! [[ $current_queue_name == *"BridgeQueue"* ]]; then
          printf "$current_queue_name $respect_ttl_enabled ${owner:-no_owner}\n" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase
     fi

     current_queue=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  "$following_queue_uri")
     following_queue_uri=$( echo ${current_queue} | jq -r '.meta.paging.nextPageUri' )

done

################################## END QUEUE PART ######################################

################################# BEGIN TOPIC PART #####################################

echo '<<<topic_statistics>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

#
# Topic statistics
#

current_topicEndpoint=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/topicEndpoints?count=1)
following_topicEndpoint_uri=$( echo ${current_topicEndpoint} | jq -r '.meta.paging.nextPageUri')

while [[ -n "$following_topicEndpoint_uri" ]]; do

  current_topicEndpoint_name=$( echo ${current_topicEndpoint} | jq -r '.data[].topicEndpointName')
  respect_ttl_enabled=$( echo ${current_topicEndpoint} | jq -r '.data[].respectTtlEnabled')
  owner=$( echo ${current_topicEndpoint} | jq -r '.data[].owner')

  rates_per_topicEndpoint=$(curl -s ${SOLACE_HOST}:${SOLACE_PORT}/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc semp-version='soltr/5_5'> <show> <topic-endpoint> <name>${current_topicEndpoint_name}</name> <rates></rates> </topic-endpoint> </show> </rpc>")
  details_per_topicEndpoint=$(curl -s ${SOLACE_HOST}:${SOLACE_PORT}/SEMP --user ${SOLACE_USER}:${SOLACE_PWD} -d "<rpc semp-version='soltr/5_5'> <show> <topic-endpoint> <name>${current_topicEndpoint_name}</name> <detail></detail> </topic-endpoint> </show> </rpc>")

  xml_rates_file=$piggypath_tmp/"rates_per_topicEndpoint.xml"
  xml_details_file=$piggypath_tmp/"details_per_topicEndpoint.xml"

  echo $rates_per_topicEndpoint > $xml_rates_file
  echo $details_per_topicEndpoint > $xml_details_file

  average_ingress_byte_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-ingress-byte-rate-per-minute/text()' $xml_rates_file)
  average_ingress_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-ingress-rate-per-minute/text()' $xml_rates_file)
  average_egress_byte_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-egress-byte-rate-per-minute/text()' $xml_rates_file)
  average_egress_rate_per_minute=$(xmllint --xpath '//rates/qendpt-data-rates/average-egress-rate-per-minute/text()' $xml_rates_file)
  num_messages_spooled=$(xmllint --xpath '//info/num-messages-spooled/text()' $xml_details_file)
  current_spool_usage_in_mb=$(xmllint --xpath '//info/current-spool-usage-in-mb/text()' $xml_details_file)

  printf  "$current_topicEndpoint_name $average_ingress_byte_rate_per_minute $average_ingress_rate_per_minute $average_egress_byte_rate_per_minute $average_egress_rate_per_minute $num_messages_spooled $current_spool_usage_in_mb \n" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

  current_topicEndpoint=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  "$following_topicEndpoint_uri")
  following_topicEndpoint_uri=$( echo ${current_topicEndpoint} | jq -r '.meta.paging.nextPageUri' )
done

echo '<<<topic_ttl_info>>>' >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

current_topicEndpoint=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  ${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config/msgVpns/${vpn}/topicEndpoints?count=1)
following_topicEndpoint_uri=$( echo ${current_topicEndpoint} | jq -r '.meta.paging.nextPageUri')

while [[(-n "$following_topicEndpoint_uri") && ("$following_topicEndpoint_uri" != "null")]]; do
#while [[ -n "$following_topicEndpoint_uri" ]]; do

     current_topicEndpoint_name=$( echo ${current_topicEndpoint} | jq -r '.data[].topicEndpointName')
     respect_ttl_enabled=$( echo ${current_topicEndpoint} | jq -r '.data[].respectTtlEnabled')
     owner=$(echo ${current_topicEndpoint} | jq -r '.data[].owner')
     printf "$current_topicEndpoint_name $respect_ttl_enabled ${owner:-no_owner} \n" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

     current_topicEndpoint=$(curl -s --user ${SOLACE_USER}:${SOLACE_PWD}  "$following_topicEndpoint_uri")
     following_topicEndpoint_uri=$( echo ${current_topicEndpoint} | jq -r '.meta.paging.nextPageUri' )

done

echo "<<<<>>>>" >> $piggypath_tmp"/piggy_"$SOLACE_HOST"_"$usecase

################################# END TOPIC PART #####################################

########################## BEGIN CLEANUP of old piggy files ##########################

ls $piggypath"/"*_$usecase | xargs rm -f {}

########################### END CLEANUP of old piggy files ############################

################## MOVE piggy files from piggypath_tmp to piggypath ###################
#written first to the tmp folder, in order to avoid the flapping of the Check_MK Agent, as the script takes app. 20 sec to write the piggy files

ls $piggypath_tmp"/"*_$usecase | xargs -I{} mv {} $piggypath