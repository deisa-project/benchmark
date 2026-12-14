#!/bin/bash
#SBATCH --job-name=gys_deisa_bench
#SBATCH --output=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/slurm-%j.log
#SBATCH --nodes=32
#SBATCH --time=00:30:00
#SBATCH --gpus-per-node=8
#SBATCH --constraint="MI250"
#SBATCH --account=gen2224
#SBATCH --exclusive


# ===== IOPS INJECTION START =====
source "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/__iops_exit_handler.sh"
source "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/__iops_atexit_sysinfo.sh"  # disable: probes.system_snapshot: false
# ===== IOPS INJECTION END =====
set -e
set -o pipefail
set -x

export DEISA_VERSION=dask

# =============================================================================
# gys_deisa_bench + deisa-dask in-situ analytics
# Adastra / MI250 partition
# =============================================================================
#
# ---------------------------------------------------------------------------
# Resource layout, per MI250 node (64 CPU cores, 8 GCDs)
# ---------------------------------------------------------------------------
#   * 8 CPUs (0,8,16,24,32,40,48,56) + the 8 GCDs -> gys_deisa_bench
#        1 MPI rank per GCD, each rank pinned to one CPU + one GCD
#   * the remaining 56 CPUs -> Dask + analytics. 
#     On the scheduler node they are split as 
#       DASK_SCHED_CPUs + DASK_SCHED_WORKER_CPUS + ANALYTICS_CPUs = 56, 
#     with DASK_SCHED_CPUS=7, DASK_SCHED_WORKER_CPUS = 42  and
#     ANALYTICS_CPUS=7 by default.
#     Worker nodes run no analytics, so their Dask workers 
#     take all 56 free CPUs (DASK_CPUS), leaving no CPU idle. 
# 
# ---------------------------------------------------------------------------
# Dask scheduler node == worker node
# ---------------------------------------------------------------------------
# Node 0 hosts the Dask scheduler and is also a normal worker node. 
#
# ---------------------------------------------------------------------------
# Logs
# ---------------------------------------------------------------------------
# Everything is written under <execution_dir>/job_<job id>_deisa/:
#   job.log         script trace (set -x) + general messages
#   scheduler.log   Dask scheduler stdout + stderr
#   dask-sched-worker.log Dask workers on scheduler node  stdout + stderr
#   dask-worker.log Dask workers stdout + stderr
#   analytics.log   deisa-dask analytics stdout + stderr
#   sim.log         gys_deisa_bench stdout + stderr (timing metrics)
#   slurm.log       Slurm-managed bootstrap log
# The working directory is the job folder, so the analytics outputs
# (fluid_moments/, hyperblock_dfdt/, checkpoint/) also land there. At exit,
# sim.log and analytics.log are copied to /lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/slurm.log so the
# IOPS parser can read the metrics.
# =============================================================================

# -----------------------------------------------------------------------------
# Paths
# -----------------------------------------------------------------------------
# Repo root: the parent of the directory iops is run from (IOPS workdir "./").
#SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR=${BASE_DIR:-$(cd "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/../../../../.." && pwd)}
TOOLCHAIN_ENV=${TOOLCHAIN_ENV:-${BASE_DIR}/toolchains/adastra/mi250/environment.sh}
VENV_ACTIVATE=${VENV_ACTIVATE:-${BASE_DIR}/.gys_env/bin/activate}

GYS_DEISA_BENCH_BIN=${GYS_DEISA_BENCH_BIN:-${BASE_DIR}/build/simulations/deisa_bench/gys_deisa_bench}
ANALYTICS_SCRIPT=${ANALYTICS_SCRIPT:-${BASE_DIR}/processing/diagnostics.py}
PDI_CONFIG=${PDI_CONFIG:-${BASE_DIR}/simulations/deisa_bench/params/pdi_out_diags.yaml}
GYS_CONF=${GYS_CONF:-/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/gys_compress.yaml}

# Base directory for this run; the job folder below is created inside it
# and becomes the working directory.
EXECUTION_DIR=${EXECUTION_DIR:-/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001}
GPU_BINDING=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/mi250_gpu_binding.sh

# All logs for this run live in <EXECUTION_DIR>/job_<job id>_deisa/.
LOG_DIR=${LOG_DIR:-${EXECUTION_DIR}/job_${SLURM_JOB_ID}_deisa}
mkdir -p "${LOG_DIR}"

# Slurm creates its own output file before the script runs; move it into
# the job folder right away (Slurm keeps writing through the same fd).
SLURM_BOOT_LOG=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/slurm-${SLURM_JOB_ID}.log
mv -f "${SLURM_BOOT_LOG}" "${LOG_DIR}/slurm.log" 2>/dev/null || true

# From here on the script's own stdout/stderr (including `set -x`) goes
# into the job folder.
exec >>"${LOG_DIR}/job.log" 2>&1

# -----------------------------------------------------------------------------
# Hardware budget
# -----------------------------------------------------------------------------
RANKS_PER_NODE=8          # one MPI rank (and one GCD) per rank
SIM_ANCHOR_CPUS=(0 8 16 24 32 40 48 56) # 1 gysela CPU per GCD
DASK_CPUS=56                   # CPUs left to Dask on each node
DASK_SCHED_CPUS=7                # CPUs the Dask Scheduler owns (analytics takes the rest)
ANALYTICS_CPUS=7
DASK_SCHED_WORKER_CPUS=$((DASK_CPUS - DASK_SCHED_CPUS - ANALYTICS_CPUS))
                    # worker nodes run no analytics, so their DASK workers take every free CPU

# The 56 CPUs not used by the gysela ranks, i.e. every CPU id that is not
# one of the anchors (multiples of 8). 
# On the scheduler node they are split into two disjoint sets: Dask takes the first 
# DASK_SCHED_CPUS + DASK_SCHED_WORKER_CPUS, analytics the remaining ANALYTICS_CPUS. 
# Worker nodes run no analytics, so their Dask workers take
# the first DASK_WORKER_CPUS (all 56 by default), leaving no CPU idle.
ALL_CPUS=()
for ((c = 0; c < 64; c++)); do
  ((c % 8 == 0)) || ALL_CPUS+=("$c")
done

# Compress a sorted CPU id list into a numactl --physcpubind range string.
compress_ranges() {
  local out="" start="" prev="" c
  for c in "$@"; do
    if [[ -z "${start}" ]]; then
      start=$c
      prev=$c
    elif ((c == prev + 1)); then
      prev=$c
    else
      if ((start == prev)); then out+="${out:+,}${start}"; else out+="${out:+,}${start}-${prev}"; fi
      start=$c
      prev=$c
    fi
  done
  if [[ -n "${start}" ]]; then
    if ((start == prev)); then out+="${out:+,}${start}"; else out+="${out:+,}${start}-${prev}"; fi
  fi
  printf '%s' "${out}"
}

ANALYTICS_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:0:ANALYTICS_CPUS}")
DASK_SCHED_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:ANALYTICS_CPUS:DASK_SCHED_CPUS}")
DASK_SCHED_WORKER_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:(ANALYTICS_CPUS+DASK_SCHED_CPUS):DASK_SCHED_WORKER_CPUS}")
DASK_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:0:DASK_CPUS}")

# -----------------------------------------------------------------------------
# Environment
# -----------------------------------------------------------------------------
cd "${LOG_DIR}"

# shellcheck source=/dev/null
source "${TOOLCHAIN_ENV}"
# shellcheck source=/dev/null
source "${VENV_ACTIVATE}"

unset LUA_PATH LUA_CPATH

export PYTHONPATH="${BASE_DIR}${PYTHONPATH:+:${PYTHONPATH}}:${VIRTUAL_ENV}/lib/python3.13/site-packages"

export GYS_DIAG_MODE=1
export OMP_NUM_THREADS=1
export MPICH_GPU_SUPPORT_ENABLED=1

# Ray (imported by deisa.ray) raises
#   "Please use HIP_VISIBLE_DEVICES instead of ROCR_VISIBLE_DEVICES"
# when ROCR_VISIBLE_DEVICES is set but HIP_VISIBLE_DEVICES is not -- and
# Slurm sets ROCR_VISIBLE_DEVICES for the job. The Ray/analytics side is
# CPU-only, so hide the GPUs from it. The simulation selects its GCD per
# rank via HIP_VISIBLE_DEVICES in the binding script (an IOPS input).
unset ROCR_VISIBLE_DEVICES
export HIP_VISIBLE_DEVICES=""

# -----------------------------------------------------------------------------
# Node layout
# -----------------------------------------------------------------------------
mapfile -t NODES < <(scontrol show hostnames "${SLURM_JOB_NODELIST}")
# NOTE: count nodes with a loop instead of the shell array-length
# expansion, whose syntax would start a Jinja comment.
NNODES=0
for _ in "${NODES[@]}"; do NNODES=$((NNODES + 1)); done
SCHEDULER_NODE="${NODES[0]}"
WORKER_NODES=("${NODES[@]:1}")
WORKER_NODELIST=""
if ((NNODES > 1)); then
  WORKER_NODELIST=$(
    IFS=,
    echo "${WORKER_NODES[*]}"
  )
fi

echo "Allocated nodes     : ${NODES[*]}"
echo "Dask scheduler node : ${SCHEDULER_NODE}"
echo "Dask worker nodes   : ${WORKER_NODELIST:-<none>}"
echo "CPUs gysela         : ${SIM_ANCHOR_CPUS[*]} (1 per GCD)"
echo "CPUs  Dask scheduler (${DASK_SCHED_CPUS})        : ${DASK_SCHED_CPU_SET}"
echo "CPUs  Dask worker on scheduler node (${DASK_SCHED_WORKER_CPUS}) : ${DASK_SCHED_WORKER_CPU_SET}"
echo "CPUs  Dask worker on other nodes (${DASK_CPUS}) : ${DASK_CPU_SET}"
echo "CPUs  analytics (${ANALYTICS_CPUS}): ${ANALYTICS_CPU_SET}"

# -----------------------------------------------------------------------------
# Dask scheduler on node 0 (also acts as a worker node)
# -----------------------------------------------------------------------------
export DASK_DISTRIBUTED__CLIENT__HEARTBEAT=7200s

rm -f /lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json

srun -N 1 -n 1 -c 128 -w "${SCHEDULER_NODE}"\
  --overlap --cpu-bind=none --export=ALL \
  numactl --localalloc --physcpubind="${DASK_SCHED_CPU_SET}" \
  dask scheduler \
    --scheduler-file=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json \
    --interface hsn0 \
  >"${LOG_DIR}/scheduler.log" 2>&1 &
SCHEDULER_PID=$!

while ! [ -f /lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json ]; do
  sleep 1
  echo -n .
done

export DEISA_DASK_SCHEDULER_ADDRESS=$(jq -r '.["address"]' /lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json)

echo "Launching 1 Dask worker on: ${SCHEDULER_NODE}"
srun -N 1 -n 1 -c 128 \
  -w "${SCHEDULER_NODE}" --overlap --cpu-bind=none --mpi=none --export=ALL \
  numactl --localalloc --physcpubind="${DASK_SCHED_WORKER_CPU_SET}" \
  dask worker --nworkers 1 --nthreads "${DASK_SCHED_WORKER_CPUS}" \
    --interface hsn0 --memory-limit 224GiB \
    --local-directory /tmp --scheduler-file=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json \
  >"${LOG_DIR}/dask-sched-worker.log" 2>&1 &
SCHEDULER_WORKER_PID=$!

# -----------------------------------------------------------------------------
# Dask workers on all other nodes
# -----------------------------------------------------------------------------
if ((NNODES > 1)); then
  echo "Launching $((NNODES - 1)) Dask worker(s) on: ${WORKER_NODELIST}"
  srun -N $((NNODES - 1)) -n $((NNODES - 1)) -c 128 \
    -w "${WORKER_NODELIST}" --overlap --cpu-bind=none --mpi=none --export=ALL \
    numactl --localalloc --physcpubind="${DASK_CPU_SET}" \
    dask worker --nworkers 1 --nthreads "${DASK_CPUS}" \
      --interface hsn0 --memory-limit 224GiB \
      --local-directory /tmp --scheduler-file=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/scheduler.json \
    >"${LOG_DIR}/dask-worker.log" 2>&1 &
  WORKER_PID=$!
fi
NWORKERS_TOTAL=$(( NNODES ))
echo -n "Waiting for ${NWORKERS_TOTAL} Dask workers "
joined=0
for _ in $(seq 1 60); do
  joined=$(cat "${LOG_DIR}"/dask-*worker*.log 2>/dev/null | grep -c "Registered to:" || true)
  ((joined >= $NWORKERS_TOTAL)) && break
  echo -n "."
  sleep 2
done
echo " (${joined}/${NWORKERS_TOTAL})"

# -----------------------------------------------------------------------------
# Cleanup: stop Dask and publish the simulation log for the IOPS parser
# -----------------------------------------------------------------------------
cleanup() {
  set +e
  echo "Stopping Dask..."
  kill ${WORKER_PID:-} ${SCHEDULER_WORKER_PID:-} ${SCHEDULER_PID:-} 2>/dev/null
  wait ${WORKER_PID:-} ${SCHEDULER_WORKER_PID:-} ${SCHEDULER_PID:-} 2>/dev/null
  if [[ -f "${SLURM_BOOT_LOG}" ]]; then
    mv -f "${SLURM_BOOT_LOG}" "${LOG_DIR}/slurm.log" 2>/dev/null
  fi
  cat "${LOG_DIR}/sim.log" "${LOG_DIR}/analytics.log" >"/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_007/runs/exec_0001/repetition_001/slurm.log" 2>/dev/null
}
trap cleanup EXIT

# -----------------------------------------------------------------------------
# Analytics (on the scheduler node; pinned to its reserved CPUs)
# -----------------------------------------------------------------------------
echo "Launching analytics: ${ANALYTICS_SCRIPT}"
numactl --localalloc --physcpubind="${ANALYTICS_CPU_SET}" \
  python3 "${ANALYTICS_SCRIPT}" \
  > "${LOG_DIR}/analytics.log" 2>&1 &
ANALYTICS_PID=$!

#export KOKKOS_TOOLS_LIBS=libkp_memory_events.so
export MPICH_GPU_SUPPORT_ENABLED=1
export MPICH_GPU_IPC_ENABLED=0

# -----------------------------------------------------------------------------
# Simulation on every node: 8 ranks/node, 1 GCD + 1 CPU per rank
# -----------------------------------------------------------------------------
SIMU_NODES=${NNODES}
SIMU_RANKS=$((SIMU_NODES * RANKS_PER_NODE))

echo "Launching simu on ${SIMU_NODES} nodes (${RANKS_PER_NODE} ranks/node, ${SIMU_RANKS} ranks total, 1 GCD/rank)"
srun -N "${SIMU_NODES}" -n "${SIMU_RANKS}" --ntasks-per-node="${RANKS_PER_NODE}" \
  --cpu-bind=none --mem-bind=none -c 16 --gpus-per-node=8 --overlap -r 0 \
  "${GPU_BINDING}" \
  "${GYS_DEISA_BENCH_BIN}" "${GYS_CONF}" "${PDI_CONFIG}" \
  >"${LOG_DIR}/sim.log" 2>&1 &
SIM_PID=$!

# -----------------------------------------------------------------------------
# Wait
# -----------------------------------------------------------------------------
ANALYTICS_RC=0
SIM_RC=0
if ((GYS_DIAG_MODE == 1)); then
  wait "${ANALYTICS_PID}" || ANALYTICS_RC=$?
  echo "Analytics over (rc=${ANALYTICS_RC})"
fi
wait "${SIM_PID}" || SIM_RC=$?
echo "Simulation over (rc=${SIM_RC})"

# -----------------------------------------------------------------------------
# Gantt diagrams (a failure here does not fail the job)
# -----------------------------------------------------------------------------
python3 "${BASE_DIR}/processing/utils/plot_gantt.py" "${LOG_DIR}" \
  -o "${LOG_DIR}/callback_gantt.png" >"${LOG_DIR}/gantt.log" 2>&1 ||
  echo "WARNING: no callback Gantt, see gantt.log" >&2
python3 "${BASE_DIR}/processing/utils/plot_task_gantt.py" "${LOG_DIR}" \
  -o "${LOG_DIR}/task_gantt.png" >>"${LOG_DIR}/gantt.log" 2>&1 ||
  echo "WARNING: no task Gantt, see gantt.log" >&2

if ((ANALYTICS_RC != 0 || SIM_RC != 0)); then
  echo "ERROR: analytics rc=${ANALYTICS_RC}, simulation rc=${SIM_RC}" >&2
  exit 1
fi
