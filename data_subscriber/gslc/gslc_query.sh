#!/bin/bash

echo "args: $*"

BASE_PATH=$(dirname "${BASH_SOURCE}")
BASE_PATH=$(cd "${BASE_PATH}"; pwd)

# source PGE env
export OPERA_HOME=/home/ops/verdi/ops/opera-pcm
export PYTHONPATH=$BASE_PATH:$OPERA_HOME:$PYTHONPATH
export PATH=$BASE_PATH:$PATH
export PYTHONDONTWRITEBYTECODE=1
export LD_LIBRARY_PATH=/opt/conda/lib:$LD_LIBRARY_PATH

# source environment
source $HOME/verdi/bin/activate

echo "##########################################"
echo "Running job to query ASFDAAC NISAR GSLC data"
date

# Historical processing of one DISP-NI k-set. The collection to query is one of the arguments in $*
# (--collection-shortname=...), which run_disp_ni_historical_processing.py takes from DISP_NI.GSLC_COLLECTION in
# settings.yaml, so switching from provisional to validated GSLCs needs no new delivery.
echo "python $OPERA_HOME/data_subscriber/daac_data_subscriber.py query --max-pending-submissions=0 $* 2>&1"
python $OPERA_HOME/data_subscriber/daac_data_subscriber.py query --max-pending-submissions=0 $* > run_job.log 2>&1

if [ $? -eq 0 ]; then
  echo "Finished running job"
  date
  exit 0
else
  echo "Failed to run daac_data_subscriber.py"
  date
  exit 1
fi

