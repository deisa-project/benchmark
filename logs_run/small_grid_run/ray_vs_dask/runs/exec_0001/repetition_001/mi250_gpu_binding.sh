#!/bin/bash
set -eu
AFFINITY_NUMACTL=('48' '56' '16' '24' '0' '8' '32' '40')
AFFINITY_GPU=('0' '1' '2' '3' '4' '5' '6' '7')
CPU_SET="${AFFINITY_NUMACTL[$SLURM_LOCALID]}"
unset ROCR_VISIBLE_DEVICES
export HIP_VISIBLE_DEVICES="${AFFINITY_GPU[$SLURM_LOCALID]}"
exec numactl --localalloc --physcpubind="${CPU_SET}" -- "${@}"