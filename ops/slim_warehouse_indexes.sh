#!/usr/bin/env bash
# Run in the user's terminal; sudo and Neo4j read their own passwords.
set -euo pipefail
if [[ ${1:-} == '--help' ]]; then
  printf '%s\n' '用法: bash ops/slim_warehouse_indexes.sh [容器名] [数据库名]' \
    '默认: warehouse-million-1109 / neo4j。保留唯一约束、LOOKUP 和旧 C 入口索引。' \
    '先建立替代索引并等待 ONLINE，再清理7项旧普通索引；不会修改节点或关系。'
  exit 0
fi
if [[ $# -gt 2 || ! ${1:-warehouse-million-1109} =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ||
      ! ${2:-neo4j} =~ ^[A-Za-z][A-Za-z0-9.-]*$ ]]; then
  printf '%s\n' '容器名或数据库名无效，请使用 --help 查看用法。' >&2
  exit 2
fi
slim_container=${1:-warehouse-million-1109}
slim_database=${2:-neo4j}
slim_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
slim_source="$slim_root/ops/neo4j/slim_runtime_indexes.cypher"
if docker info >/dev/null 2>&1; then
  slim_docker=(docker)
else
  sudo -v
  slim_docker=(sudo -n docker)
fi
slim_running=$("${slim_docker[@]}" inspect --format '{{.State.Running}}' "$slim_container")
if [[ "$slim_running" != true ]]; then
  printf '容器未运行：%s\n' "$slim_container" >&2
  exit 1
fi
slim_target="/tmp/warehouse-slim-indexes-$(date +%s)-$$.cypher"
slim_cleanup() {
  "${slim_docker[@]}" exec "$slim_container" rm -f -- "$slim_target" >/dev/null 2>&1 || true
}
trap slim_cleanup EXIT
"${slim_docker[@]}" cp "$slim_source" "$slim_container:$slim_target"
# Fail-fast is essential: a failed replacement or awaitIndexes must never be
# followed by DROP INDEX, even if the shell's file-error defaults change.
"${slim_docker[@]}" exec -it "$slim_container" cypher-shell \
  -u neo4j -d "$slim_database" --fail-fast --file "$slim_target"
printf '索引清理完成：%s / %s。\n' "$slim_container" "$slim_database"
