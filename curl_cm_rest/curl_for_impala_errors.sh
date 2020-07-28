#!/bin/bash

f_set_cm_api() {
  case $1 in
    SZP)
      CM_USER="CM_AE_SZP"
      CM_PW='cm!AE:szp'
      SERVER="https://sz0vm142.de.bosch.com"
      CLUSTER="aeszpprod"
    ;;
    ANP)
      CM_USER="CM_AE_ANP"
      CM_PW='cm!AE:anp'
      SERVER="https://an0vm003.de.bosch.com"
      CLUSTER="aeanpprod"
    ;;
    CLJP)
      CM_USER="CM_AE_CLJP"
      CM_PW='cm!AE:cljp'
      SERVER="https://cljvm088.emea.bosch.com"
      CLUSTER="aecljpprod"
    ;;
    HTVP)
      CM_USER="CM_AE_HTVP"
      CM_PW='cm!AE:htvp'
      SERVER="https://htvvm284.emea.bosch.com"
      CLUSTER="aehtvpprod"
    ;;
    JUP1)
      CM_USER="CM-AnalyticsPlatform-AE"
      CM_PW='i4.0@ae!84d2x'
      SERVER="https://ju2avm003.us.bosch.com"
      CLUSTER="aejup1prod"
    ;;
    MOP)
      CM_USER="CM-AnalyticsPlatform-AE"
      CM_PW='i4.0@ae!84d2x'
      SERVER="https://mo0vm003.emea.bosch.com"
      CLUSTER="aemopprod"
    ;;
    RBEM)
      CM_USER="CM_AE_MDP"
      CM_PW='cm!AE:mdp'
      SERVER="https://md0vm65.emea.bosch.com"
      CLUSTER="aemdpprod"
    ;;
    NH3P)
      CM_USER="CM_AE_NH3P"
      CM_PW='cm!AE:nh3p'
      SERVER="https://nh3vm077.apac.bosch.com"
      CLUSTER="aenh3pprod"
    ;;
    SZHP1)
      CM_USER="CM-AnalyticsPlatform-AE"
      CM_PW='i4.0@ae!84d2x'
      SERVER="https://szhvm093.apac.bosch.com"
      CLUSTER="aeszhp1prod"
    ;;
    RTP2)
      CM_USER="CM_AE_RTP2"
      CM_PW='cm!AE:rtp2'
      SERVER="https://rt0vm772.de.bosch.com"
      CLUSTER="aertp2prod"
    ;;
    *)
      echo "Plant identifier unknown."
      echo "Please choose ANP, CLJP, HTVP, JUP1, NH3P, MOP, RBEM, RTP2, SZP or SZHP1. "
      exit
    ;;
  esac
  export CM_USER CM_PW SERVER CLUSTER
}


f_curl_query_details() {
  JQ="${HOME}/jq/jq-linux64" #DL from https://stedolan.github.io/jq/download/ here Linux jq 1.6 binaries for 64-bit as available here: https://github.com/stedolan/jq/releases/download/jq-1.6/jq-linux64
  CM_DATE="$(date -I)"

  CURLRES=$( curl -u ${CM_USER}:${CM_PW} "${SERVER}:7183/api/v10/clusters/${CLUSTER}/services/impala/impalaQueries?filter=query_state=EXCEPTION&from=${CM_DATE}&limit=1000" 2>/dev/null | $JQ '.queries' | $JQ '.[] | {user: .user, startTime: .startTime, endTime: .endTime, database: .database, queryId: .queryId, statement: .statement, query_status: .attributes.query_status}'  | sed 's/ \* / + /g' )

  for t in $( echo $CURLRES  | $JQ | grep "[start|end]Time" | cut -d'"' -f4 ) ; do
    nt=$( TZ=CET date -d"$t" -Iseconds)
    CURLRES=$(echo $CURLRES | sed "s/$t/$nt/g")
  done
  echo $CURLRES | sed 's/ + / \* /g' | $JQ
  echo
}

INPUT="$1"

if [ "$INPUT" ==  "ALL" ] ; then
  for p in ANP CLJP HTVP JUP1 NH3P MOP RBEM RTP2 SZP SZHP1; do
    f_set_cm_api $p
    f_curl_query_details
  done
else
  for p in $INPUT ; do
    f_set_cm_api $p
    f_curl_query_details
  done
fi
