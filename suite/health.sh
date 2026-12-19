#!/bin/bash
# Lecture seule. Une valeur absente ou une ressource insuffisante bloque le départ.
set -euo pipefail
export LC_ALL=C
awk '/MemAvailable:/{a=$2} END{print "RAM_KIB",a; if(a<3145728)exit 75}' /proc/meminfo
df --output=avail -k . | awk 'NR==2{v=$1}END{print "DISQUE_KIB",v; if(v<=5242880)exit 75}'
awk '$1=="full"{split($2,a,"=");v=a[2]} END{print "IO_FULL_10S",v; if(v=="" || v+0>20)exit 75}' /proc/pressure/io
awk '$1=="some"{split($2,a,"=");v=a[2]} END{print "CPU_PSI_10S",v; if(v=="" || v+0>60)exit 75}' /proc/pressure/cpu
vmstat -n 1 7 | awk 'NR>3 {s+=$14;q+=$1;n++;if($14>=60 || $1>16)hot++}
  END{if(n!=6)exit 75;print "CPU_SYSTEM",s/n,"RUN_QUEUE",q/n; if(s/n>=35 || q/n>6 || hot>=2)exit 75}'
