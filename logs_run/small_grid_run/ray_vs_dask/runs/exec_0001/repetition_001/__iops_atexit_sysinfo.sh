#!/bin/bash
# IOPS System Probe - Collects system information from compute node
# This file is auto-generated and sourced by the main script.
# It registers with the exit handler to collect info after the benchmark completes.

_iops_detect_pfs() {
  _pfs_result=""
  while read -r _fs _type _size _used _avail _pct _mount; do
    [ -z "$_mount" ] && continue
    [[ "$_fs" == "Filesystem" ]] && continue
    if [[ "$_type" =~ ^(lustre|gpfs|beegfs|cephfs|panfs|wekafs|pvfs2|orangefs|glusterfs)$ ]]; then
      [ -n "$_pfs_result" ] && _pfs_result="$_pfs_result,"
      _pfs_result="${_pfs_result}${_type}:${_mount}"
    elif [[ "$_type" == "fuse" ]] && [[ "$_mount" =~ (beegfs|lustre|gpfs|ceph|panfs|weka|pvfs|orangefs|gluster) ]]; then
      [ -n "$_pfs_result" ] && _pfs_result="$_pfs_result,"
      _pfs_result="${_pfs_result}fuse:${_mount}"
    fi
  done < <(df -T 2>/dev/null)
  echo "$_pfs_result"
}

_iops_collect_sysinfo() {
  (
    _iops_sysinfo="/lus/scratch/CT5/gen2224/hstrappazzon/gysela-mini-app_insitu/benchmark/run_009/runs/exec_0001/repetition_001/__iops_sysinfo.json"
    {
      echo "{"
      echo "  \"hostname\": \"$(hostname 2>/dev/null || echo 'unknown')\","
      echo "  \"cpu_model\": \"$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2 | sed 's/^[ \t]*//' | sed 's/"/\\"/g' || echo 'unknown')\","
      echo "  \"cpu_cores\": $(getconf _NPROCESSORS_CONF 2>/dev/null || nproc 2>/dev/null || echo 0),"
      echo "  \"memory_kb\": $(awk '/MemTotal/{print $2}' /proc/meminfo 2>/dev/null || echo 0),"
      echo "  \"kernel\": \"$(uname -r 2>/dev/null || echo 'unknown')\","
      echo "  \"os\": \"$(grep -m1 PRETTY_NAME /etc/os-release 2>/dev/null | cut -d= -f2 | tr -d '\"' || uname -s 2>/dev/null || echo 'unknown')\","
      echo "  \"ib_devices\": \"$(ls /sys/class/infiniband/ 2>/dev/null | tr '\n' ',' | sed 's/,$//' || echo '')\","
      echo "  \"filesystems\": \"$(_iops_detect_pfs)\","

      # GPU detection (vendor-agnostic, NVIDIA first).
      # Probe with `nvidia-smi -L` before querying: on CPU-only nodes the binary
      # may exist but fail to reach the driver, in which case nvidia-smi prints
      # the error to stdout and the query output corrupts the sysinfo JSON.
      _gpu_count=0
      _gpu_model=""
      _gpu_driver=""
      _gpu_memory_mib=0
      if command -v nvidia-smi >/dev/null 2>&1 && nvidia-smi -L >/dev/null 2>&1; then
        _gpu_count=$(nvidia-smi --query-gpu=count --format=csv,noheader,nounits 2>/dev/null | head -1 | tr -d ' \n')
        _gpu_model=$(nvidia-smi --query-gpu=name --format=csv,noheader 2>/dev/null | head -1 | tr -d '\n' | sed 's/"/\\"/g')
        _gpu_driver=$(nvidia-smi --query-gpu=driver_version --format=csv,noheader 2>/dev/null | head -1 | tr -d ' \n')
        _gpu_memory_mib=$(nvidia-smi --query-gpu=memory.total --format=csv,noheader,nounits 2>/dev/null | head -1 | tr -d ' \n')
      fi
      # Defensive: integer fields must be digits-only or JSON becomes invalid.
      case "$_gpu_count" in (''|*[!0-9]*) _gpu_count=0 ;; esac
      case "$_gpu_memory_mib" in (''|*[!0-9]*) _gpu_memory_mib=0 ;; esac
      echo "  \"gpu_count\": $_gpu_count,"
      echo "  \"gpu_model\": \"$_gpu_model\","
      echo "  \"gpu_driver\": \"$_gpu_driver\","
      echo "  \"gpu_memory_mib\": $_gpu_memory_mib,"

      echo "  \"duration_seconds\": ${SECONDS}"
      echo "}"
    } > "$_iops_sysinfo"
  ) 2>/dev/null || true
}

# Register with the centralized exit handler
_iops_register_exit "_iops_collect_sysinfo"
