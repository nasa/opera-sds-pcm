#!/bin/bash
BASE_PATH=$(dirname "${BASH_SOURCE}")
BASE_PATH=$(cd "${BASE_PATH}"; pwd)

set -e


# Set PYTHONPATH
export PYTHONPATH=/home/ops/verdi/ops/CNM_product_delivery:$PYTHONPATH
export PATH=$BASE_PATH:$PATH
export PGE=$(basename "${BASE_PATH}")
export PYTHONDONTWRITEBYTECODE=1

CONTEXT_FILE="_context.json"
WRAPPER="product_delivery.utils.send_notify_msg"
WORKDIR=$PWD

echo "Setting workdir as $WORKDIR"

# source environment
source $HOME/verdi/bin/activate

echo "Waiting for 6 (GRQ refresh interval + 1s) seconds to allow for GRQ documents to be indexed"
sleep 6

#$HOME/verdi/ops/CNM_product_delivery/product_delivery/utils/send_notify_msg.py $CONTEXT_FILE --reuse_md5
#$HOME/verdi/ops/CNM_product_delivery/product_delivery/utils/send_notify_msg.py $CONTEXT_FILE > run_job.log 2>&1
python $HOME/verdi/ops/opera-pcm/tools/cnms_filter_and_send.py $CONTEXT_FILE > run_job.log 2>&1

if [[ -f "_filter_message_details.txt" && -f "_alt_msg_details.txt" ]]; then
  cat "_filter_message_details.txt" "_alt_msg_details.txt" > "_temp_message.txt"
  mv "_temp_message.txt" "_alt_msg_details.txt"
elif [[ -f "_filter_message_details.txt" && ! -f "_alt_msg_details.txt" ]]; then
  mv "_filter_message_details.txt" "_alt_msg_details.txt"
fi

echo "Done"
