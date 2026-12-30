#!/usr/bin/env bash
# Align the existing warehouse container with the 2026-12-21 LaDe resource settings.
# Default invocation previews the change. Environment overrides require recreation.
set -Eeuo pipefail

rewrite_config() {
  awk '
    /^[[:space:]]*(server[.]memory[.](heap[.](initial_size|max_size)|pagecache[.]size)|dbms[.]memory[.]transaction[.]total[.]max)[[:space:]]*=/ { next }
    { print }
    END {
      print "server.memory.heap.initial_size=2G"
      print "server.memory.heap.max_size=2G"
      print "server.memory.pagecache.size=2G"
    }
  ' "$1"
}

main() {
  local mode=${1:---dry-run}
  case "$mode" in
    --dry-run|--apply) ;;
    *) printf '用法：bash %s [--dry-run|--apply]\n' "$0" >&2; return 2 ;;
  esac
  if [[ $# -gt 1 ]]; then
    printf '只接受一个参数。\n' >&2
    return 2
  fi

  local target=embodied_warehouse project_root
  project_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
  printf '%s\n' \
    '目标：embodied_warehouse' \
    'CPU：4 核等效；容器 RAM：6 GiB；swap 保持无额外上限。' \
    'JVM 初始/最大堆：2 GiB；Neo4j 页缓存：2 GiB。' \
    '事务总内存：恢复默认按最大堆 70% 计算，约 1.4 GiB。' \
    '应用时会备份配置并停止、启动目标容器；有启动内存变量时会保留旧容器并重建同名容器。'
  if [[ "$mode" == --dry-run ]]; then
    printf '当前为预览；应用命令：sudo bash %q --apply\n' "$0"
    return 0
  fi

  local running env_keys conf_mount data_source config_dir config_file backup_dir
  running=$(docker inspect --format '{{.State.Running}}' "$target")
  if [[ "$running" != true ]]; then
    printf '目标容器未运行；尚未修改配置。\n' >&2
    return 1
  fi

  # Never print the full environment: it may contain authentication credentials.
  env_keys=$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$target" |
    awk -F= '$1 ~ /^(NEO4J_server_memory_heap_initial__size|NEO4J_server_memory_heap_max__size|NEO4J_server_memory_pagecache_size|NEO4J_dbms_memory_transaction_total_max|HEAP_SIZE|JAVA_TOOL_OPTIONS|JDK_JAVA_OPTIONS|_JAVA_OPTIONS)$/ {print $1}
      $1 == "NEO4J_server_jvm_additional" && $0 ~ /-Xm[sx]/ {print $1}')
  if [[ -n "$env_keys" ]]; then
    printf '发现启动内存环境变量，使用保留数据和原配置的重建流程。\n'
    exec "$project_root/run_in_lade.sh" python -B "$project_root/ops/align_warehouse_resources.py" --apply
  fi
  conf_mount=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/conf"}}{{.Source}}{{end}}{{end}}' "$target")
  if [[ -n "$conf_mount" ]]; then
    printf '目标使用 /conf 挂载，需修改其宿主配置源；尚未修改配置。\n' >&2
    return 1
  fi
  data_source=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}' "$target")
  if [[ "$data_source" != /data/zc/datasets/warehouse/neo4j_ab/embodied_warehouse ]]; then
    printf '目标 /data 挂载与已核实路径不一致；尚未修改配置。\n' >&2
    return 1
  fi

  config_dir=$(docker exec "$target" sh -ec 'printf "%s" "${NEO4J_CONF:-/var/lib/neo4j/conf}"')
  config_file=${config_dir%/}/neo4j.conf
  mkdir -p "$project_root/data/codex_ops"
  backup_dir=$(mktemp -d "$project_root/data/codex_ops/warehouse-align-$(date +%Y%m%d-%H%M%S)-XXXXXX")
  chmod 700 "$backup_dir"
  docker cp "$target:$config_file" "$backup_dir/neo4j.conf.before"
  chmod 600 "$backup_dir/neo4j.conf.before"
  docker inspect --format '{"Memory":{{.HostConfig.Memory}},"MemorySwap":{{.HostConfig.MemorySwap}},"NanoCpus":{{.HostConfig.NanoCpus}},"CpuQuota":{{.HostConfig.CpuQuota}},"CpuPeriod":{{.HostConfig.CpuPeriod}}}' "$target" > "$backup_dir/resources.before.json"
  rewrite_config "$backup_dir/neo4j.conf.before" > "$backup_dir/neo4j.conf.after"
  chmod 600 "$backup_dir/neo4j.conf.after" "$backup_dir/resources.before.json"
  printf '备份：%s\n' "$backup_dir"

  # Writing through stdin preserves the existing config file ownership and mode.
  docker exec -i --user 0 "$target" sh -ec 'cat > "$1"' sh "$config_file" < "$backup_dir/neo4j.conf.after"
  if ! docker exec --user neo4j "$target" neo4j-admin server validate-config; then
    docker exec -i --user 0 "$target" sh -ec 'cat > "$1"' sh "$config_file" < "$backup_dir/neo4j.conf.before"
    printf '配置校验失败，已恢复原配置；未停止容器。\n' >&2
    return 1
  fi

  docker stop --time 120 "$target"
  if ! docker update --cpus=4 --memory=6g --memory-swap=-1 "$target"; then
    printf '资源更新失败，目标目前已停止；原配置和原资源值位于 %s。\n' "$backup_dir" >&2
    return 1
  fi
  if ! docker start "$target"; then
    printf '启动失败；请检查容器日志，备份位于 %s。\n' "$backup_dir" >&2
    return 1
  fi

  docker inspect --format 'Memory={{.HostConfig.Memory}} MemorySwap={{.HostConfig.MemorySwap}} NanoCpus={{.HostConfig.NanoCpus}}' "$target"
  printf '%s\n' \
    '配置已应用，容器已发出启动请求。等待数据库就绪后，用 SHOW SETTINGS 核对实际值。' \
    '预期 Memory=6442450944，MemorySwap=-1，NanoCpus=4000000000。'
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
