#!/bin/bash
#SBATCH --job-name=gys_deisa_bench
#SBATCH --output=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/slurm-%j.log
#SBATCH --nodes=2
#SBATCH --time=00:15:00
#SBATCH --gpus-per-node=8
#SBATCH --constraint="MI250"
#SBATCH --account=gen2224
#SBATCH --exclusive


# ===== IOPS INJECTION START =====
source "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/__iops_exit_handler.sh"
source "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/__iops_atexit_sysinfo.sh"  # disable: probes.system_snapshot: false
# ===== IOPS INJECTION END =====
set -e
set -o pipefail
set -x

export DEISA_VERSION=ray

# =============================================================================
# gys_deisa_bench + deisa-ray in-situ analytics
# Adastra / MI250 partition
# =============================================================================
#
# ---------------------------------------------------------------------------
# Resource layout, per MI250 node (64 CPU cores, 8 GCDs)
# ---------------------------------------------------------------------------
#   * 8 CPUs (0,8,16,24,32,40,48,56) + the 8 GCDs -> gys_deisa_bench
#        1 MPI rank per GCD, each rank pinned to one CPU + one GCD
#   * the remaining 56 CPUs -> Ray + analytics. On the head node they are
#     split as RAY_CPUS + ANALYTICS_CPUS = 56, with RAY_CPUS=49 and
#     ANALYTICS_CPUS=7 by default: the Ray head is pinned to its 49 CPUs,
#     analytics to the 7 CPUs reserved for it. Worker nodes run no
#     analytics, so their Ray workers take all 56 free CPUs
#     (RAY_WORKER_CPUS), leaving no CPU idle. Ray is told its budget
#     through `ray start --num-cpus=...`, so Ray tasks never use more
#     than the CPUs advertised on the node they run on. Change the split
#     with, e.g., `RAY_CPUS=40 sbatch launch-...sh`, or
#     `RAY_WORKER_CPUS=49` to leave the last 7 CPUs idle on workers too.
#
# ---------------------------------------------------------------------------
# Ray head node == worker node
# ---------------------------------------------------------------------------
# Node 0 hosts the Ray head. In Ray the head node is *also* a normal
# worker node: `ray start --head` starts a raylet there and Ray will
# schedule tasks and actors on it like on any other node. We therefore
# do NOT launch a second `ray start --address ...` worker on node 0 --
# only nodes 1..N-1 join as workers.
#
# ---------------------------------------------------------------------------
# Logs
# ---------------------------------------------------------------------------
# Everything is written under <execution_dir>/job_<job id>_deisa/:
#   job.log         script trace (set -x) + general messages
#   ray-head.log    Ray head   stdout + stderr
#   ray-worker.log  Ray workers stdout + stderr
#   analytics.log   deisa-ray analytics stdout + stderr
#   sim.log         gys_deisa_bench stdout + stderr (timing metrics)
#   slurm.log       Slurm-managed bootstrap log
# The working directory is the job folder, so the analytics outputs
# (fluid_moments/, hyperblock_dfdt/, checkpoint/) also land there. At exit,
# sim.log and analytics.log are copied to /lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/slurm.log so the
# IOPS parser can read the metrics.
# =============================================================================

# -----------------------------------------------------------------------------
# Paths
# -----------------------------------------------------------------------------
# Repo root: the parent of the directory iops is run from (IOPS workdir "./").
#SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR=${BASE_DIR:-$(cd "/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/../../../../.." && pwd)}
TOOLCHAIN_ENV=${TOOLCHAIN_ENV:-${BASE_DIR}/toolchains/adastra/mi250/environment.sh}
VENV_ACTIVATE=${VENV_ACTIVATE:-${BASE_DIR}/.gys_env/bin/activate}

GYS_DEISA_BENCH_BIN=${GYS_DEISA_BENCH_BIN:-${BASE_DIR}/build/simulations/deisa_bench/gys_deisa_bench}
ANALYTICS_SCRIPT=${ANALYTICS_SCRIPT:-${BASE_DIR}/processing/diagnostics.py}
PDI_CONFIG=${PDI_CONFIG:-${BASE_DIR}/simulations/deisa_bench/params/pdi_out_diags.yaml}
GYS_CONF=${GYS_CONF:-/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/gys_compress.yaml}

# Base directory for this run; the job folder below is created inside it
# and becomes the working directory.
EXECUTION_DIR=${EXECUTION_DIR:-/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001}
GPU_BINDING=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/mi250_gpu_binding.sh

# All logs for this run live in <EXECUTION_DIR>/job_<job id>_deisa/.
LOG_DIR=${LOG_DIR:-${EXECUTION_DIR}/job_${SLURM_JOB_ID}_deisa}
mkdir -p "${LOG_DIR}"

# Slurm creates its own output file before the script runs; move it into
# the job folder right away (Slurm keeps writing through the same fd).
SLURM_BOOT_LOG=/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/slurm-${SLURM_JOB_ID}.log
mv -f "${SLURM_BOOT_LOG}" "${LOG_DIR}/slurm.log" 2>/dev/null || true

# From here on the script's own stdout/stderr (including `set -x`) goes
# into the job folder.
exec >>"${LOG_DIR}/job.log" 2>&1

# -----------------------------------------------------------------------------
# Hardware budget
# -----------------------------------------------------------------------------
RANKS_PER_NODE=8          # one MPI rank (and one GCD) per rank
SIM_ANCHOR_CPUS=(0 8 16 24 32 40 48 56) # 1 gysela CPU per GCD
RAY_ANALYTICS_CPUS=56                   # CPUs left to Ray + analytics on each node
RAY_CPUS=${RAY_CPUS:-49}                # CPUs the Ray head owns (analytics takes the rest)
RAY_WORKER_CPUS=${RAY_WORKER_CPUS:-${RAY_ANALYTICS_CPUS}} # worker nodes run no analytics,
                                        # so their Ray workers take every free CPU
ANALYTICS_CPUS=$((RAY_ANALYTICS_CPUS - RAY_CPUS))
RAY_PORT=6379

if ((RAY_CPUS < 0 || RAY_CPUS > RAY_ANALYTICS_CPUS)); then
  echo "ERROR: RAY_CPUS must be in [0, ${RAY_ANALYTICS_CPUS}] (got ${RAY_CPUS})" >&2
  exit 1
fi
if ((RAY_WORKER_CPUS < 0 || RAY_WORKER_CPUS > RAY_ANALYTICS_CPUS)); then
  echo "ERROR: RAY_WORKER_CPUS must be in [0, ${RAY_ANALYTICS_CPUS}] (got ${RAY_WORKER_CPUS})" >&2
  exit 1
fi

# The 56 CPUs not used by the gysela ranks, i.e. every CPU id that is not
# one of the anchors (multiples of 8). On the head node they are split into
# two disjoint sets: Ray takes the first RAY_CPUS, analytics the remaining
# ANALYTICS_CPUS. Worker nodes run no analytics, so their Ray workers take
# the first RAY_WORKER_CPUS (all 56 by default), leaving no CPU idle.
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

RAY_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:0:RAY_CPUS}")
ANALYTICS_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:RAY_CPUS}")
RAY_WORKER_CPU_SET=$(compress_ranges "${ALL_CPUS[@]:0:RAY_WORKER_CPUS}")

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
HEAD_NODE="${NODES[0]}"
WORKER_NODES=("${NODES[@]:1}")
WORKER_NODELIST=""
if ((NNODES > 1)); then
  WORKER_NODELIST=$(
    IFS=,
    echo "${WORKER_NODES[*]}"
  )
fi

echo "Allocated nodes     : ${NODES[*]}"
echo "Ray head node   : ${HEAD_NODE}"
echo "Ray worker nodes: ${WORKER_NODELIST:-<none>}"
echo "CPUs  gysela       : ${SIM_ANCHOR_CPUS[*]} (1 per GCD)"
echo "CPUs  Ray head (${RAY_CPUS})     : ${RAY_CPU_SET}"
echo "CPUs  Ray worker (${RAY_WORKER_CPUS})   : ${RAY_WORKER_CPU_SET}"
echo "CPUs  analytics (${ANALYTICS_CPUS}): ${ANALYTICS_CPU_SET}"

# -----------------------------------------------------------------------------
# Ray head on node 0 (also acts as a worker node)
# -----------------------------------------------------------------------------
HEAD_IP=$(
  srun -N 1 -n 1 -w "${HEAD_NODE}" --overlap --cpu-bind=none \
    bash -c "ip -4 -o addr show hsn0 | awk '{print \$4}' | cut -d/ -f1"
)

echo "Launching Ray head on ${HEAD_NODE} (${HEAD_IP}:${RAY_PORT})"
srun -N 1 -n 1 -w "${HEAD_NODE}" --overlap --cpu-bind=none --export=ALL \
  bash -c "
        set -eu
        unset ROCR_VISIBLE_DEVICES
        export HIP_VISIBLE_DEVICES=''
        echo '[Ray HEAD] hostname:' \$(hostname)
        echo '[Ray HEAD] CPU set : ${RAY_CPU_SET}'
        numactl --physcpubind='${RAY_CPU_SET}' \
            ray start \
                --head \
                --node-ip-address='${HEAD_IP}' \
                --port=${RAY_PORT} \
                --num-cpus=${RAY_CPUS} \
                --disable-usage-stats \
                --block
    " >"${LOG_DIR}/ray-head.log" 2>&1 &

# Wait until the head GCS port accepts connections.
echo -n "Waiting for Ray head "
for _ in $(seq 1 60); do
  if (exec 3<>/dev/tcp/"${HEAD_IP}"/"${RAY_PORT}") 2>/dev/null; then
    exec 3<&- 3>&-
    break
  fi
  echo -n "."
  sleep 2
done
echo " ready"

# deisa-ray locates the head node through the Ray dashboard state API
# (http://127.0.0.1:8265), so make sure the dashboard is reachable.
echo -n "Waiting for Ray dashboard "
dashboard_up=0
for _ in $(seq 1 30); do
  if (exec 3<>/dev/tcp/"${HEAD_IP}"/8265) 2>/dev/null; then
    exec 3<&- 3>&-
    dashboard_up=1
    break
  fi
  echo -n "."
  sleep 2
done
if ((dashboard_up)); then
  echo " up (${HEAD_IP}:8265)"
else
  echo " NOT reachable on ${HEAD_IP}:8265"
  echo "WARNING: deisa-ray needs the Ray dashboard; check ray-head.log and the ray[default] deps." >&2
fi

# -----------------------------------------------------------------------------
# Ray workers on all other nodes (the head node is already a worker)
# -----------------------------------------------------------------------------
if ((NNODES > 1)); then
  echo "Launching Ray workers on: ${WORKER_NODELIST}"
  srun -N $((NNODES - 1)) -n $((NNODES - 1)) --ntasks-per-node=1 \
    -w "${WORKER_NODELIST}" --overlap --cpu-bind=none --export=ALL \
    bash -c "
            set -eu
            unset ROCR_VISIBLE_DEVICES
            export HIP_VISIBLE_DEVICES=''
            node_ip=\$(ip -o -4 addr show hsn0 | awk '{print \$4}' | cut -d/ -f1)
            echo '[Ray WORKER] hostname: '\$(hostname)' ip:' \$node_ip
            numactl --physcpubind='${RAY_WORKER_CPU_SET}' \
                ray start \
                    --address='${HEAD_IP}:${RAY_PORT}' \
                    --node-ip-address=\$node_ip \
                    --num-cpus=${RAY_WORKER_CPUS} \
                    --disable-usage-stats \
                    --block
        " >"${LOG_DIR}/ray-worker.log" 2>&1 &

  # Wait (best effort) until all worker nodes have joined the cluster.
  echo -n "Waiting for ${NNODES} Ray nodes "
  for _ in $(seq 1 60); do
    joined=$(ray status --address="${HEAD_IP}:${RAY_PORT}" 2>/dev/null |
      grep -cE '^[[:space:]]*[0-9]+ node_' || true)
    if ((joined >= NNODES)); then
      break
    fi
    echo -n "."
    sleep 2
  done
  echo " (${joined:-?}/${NNODES})"
fi

# -----------------------------------------------------------------------------
# Cleanup: stop Ray and publish the simulation log for the IOPS parser
# -----------------------------------------------------------------------------
cleanup() {
  echo "Stopping Ray..."
  ray stop --force >/dev/null 2>&1 || true
  if ((NNODES > 1)); then
    srun -N $((NNODES - 1)) -n $((NNODES - 1)) --ntasks-per-node=1 \
      -w "${WORKER_NODELIST}" --overlap --cpu-bind=none \
      bash -c 'ray stop --force' >/dev/null 2>&1 || true
  fi
  # Safety net: if the bootstrap log was recreated in the submit dir, move it.
  if [[ -f "${SLURM_BOOT_LOG}" ]]; then
    mv -f "${SLURM_BOOT_LOG}" "${LOG_DIR}/slurm.log" 2>/dev/null || true
  fi
  # Publish the simulation and analytics outputs where the IOPS parser expects them.
  cat "${LOG_DIR}/sim.log" "${LOG_DIR}/analytics.log" >"/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_001/runs/exec_0002/repetition_001/slurm.log" 2>/dev/null || true
}
trap cleanup EXIT

# -----------------------------------------------------------------------------
# Analytics (on the head anode; pinned to its reserved CPUs)
# -----------------------------------------------------------------------------
# Select deisa-ray's experimental distributed (Dask-on-Ray) scheduling:
# distributed_scheduling is 0 or 1 depending on the deisa_mode sweep value.
# It is read by Deisa.__init__ (window_handler); set inline so it is scoped
# to the analytics process and not inherited by the simulation step. The
# wrapper echoes the value into analytics.log so the effective environment
# of the analytics process is verifiable at runtime.

# -----------------------------------------------------------------------------
# Warm up the Ray worker pool before analytics submits its first Dask graph
# -----------------------------------------------------------------------------
# `ray start --num-cpus` only advertises resources: Ray starts worker
# processes lazily on the first task. Submit one brief task per advertised
# CPU now so the pool is already running when analytics connects. The
# workers then stay idle in Ray's pool for the first analytics graph.
echo "Warming up Ray workers..."
RAY_WARMUP_ADDRESS="${HEAD_IP}:${RAY_PORT}" python3 - <<'PY'
import os
import time

import ray

ray.init(address=os.environ["RAY_WARMUP_ADDRESS"])

@ray.remote(num_cpus=1)
def _warm_up(delay):
    time.sleep(delay)

count = int(ray.available_resources().get("CPU", 0))
if count > 0:
    t0 = time.time()
    ray.get([_warm_up.remote(1.0) for _ in range(count)])
    print(f"[ray] warmed up {count} workers in {time.time() - t0:.2f}s", flush=True)
ray.shutdown()
PY

echo "Launching analytics: ${ANALYTICS_SCRIPT}"
DEISA_DISTRIBUTED_SCHEDULING=0 \
  bash -c 'echo "[analytics] DEISA_DISTRIBUTED_SCHEDULING=${DEISA_DISTRIBUTED_SCHEDULING}"; exec numactl --physcpubind="$1" python3 "$2"' \
  _ "${ANALYTICS_CPU_SET}" "${ANALYTICS_SCRIPT}" \
  >"${LOG_DIR}/analytics.log" 2>&1 &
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
