#!/usr/bin/env bash
# 在专用 CNB 环境启动官方 QuickPizza 单体栈；不修改本机 PostgreSQL。
set -euo pipefail
# 上游配置需允许非 root 容器读取；凭证仅通过环境传递，不写入文件。
umask 022

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
UPSTREAM="$ROOT/.runtime/quickpizza"
REPOSITORY="https://github.com/grafana/quickpizza.git"
REVISION="68840258987c81f494f0d8f32d71d5b493eb826f"
ACTION="${1:-start}"

if [[ $# -gt 1 || ! "$ACTION" =~ ^(start|stop|status)$ ]]; then
  printf '%s\n' '用法：bash start.sh [start|stop|status]' >&2
  exit 1
fi

for tool in git docker; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf '缺少必要工具：%s\n' "$tool" >&2
    exit 1
  fi
done

docker info >/dev/null
COMPOSE_VERSION="$(docker compose version --short)"
if [[ ! "$COMPOSE_VERSION" =~ ^v?([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  printf '无法识别 Compose 稳定版本：%s\n' "$COMPOSE_VERSION" >&2
  exit 1
fi
MAJOR="${BASH_REMATCH[1]}"
MINOR="${BASH_REMATCH[2]}"
PATCH="${BASH_REMATCH[3]}"
if (( MAJOR < 2 || (MAJOR == 2 && (MINOR < 24 || (MINOR == 24 && PATCH < 4))) )); then
  printf '%s\n' '需要 Docker Compose >= 2.24.4，以正确替换端口映射。' >&2
  exit 1
fi

# 只从环境接收凭证，不落盘、不在参数或日志中打印。
: "${GRAFANA_ADMIN_PASSWORD:?请先设置 CNB 个人变量 GRAFANA_ADMIN_PASSWORD}"
: "${QUICKPIZZA_DB_PASSWORD:?请先设置 CNB 个人变量 QUICKPIZZA_DB_PASSWORD}"
if [[ ! "$QUICKPIZZA_DB_PASSWORD" =~ ^[0-9a-fA-F]{32,}$ ]]; then
  printf '%s\n' 'QUICKPIZZA_DB_PASSWORD 必须是至少 32 位的随机十六进制字符串，避免数据库 URI 转义歧义。' >&2
  exit 1
fi
export GRAFANA_ADMIN_PASSWORD QUICKPIZZA_DB_PASSWORD

if [[ ! -e "$UPSTREAM" ]]; then
  if [[ "$ACTION" != start ]]; then
    printf '%s\n' '尚未初始化上游源码，请先执行 bash start.sh。' >&2
    exit 1
  fi
  mkdir -p -- "$ROOT/.runtime"
  git init --quiet "$UPSTREAM"
  git -C "$UPSTREAM" remote add origin "$REPOSITORY"
  git -C "$UPSTREAM" fetch --depth=1 origin "$REVISION"
  git -C "$UPSTREAM" checkout --quiet --detach "$REVISION"
fi

# 已有目录只核对，不自动修复、重置或删除，避免覆盖用户工作。
if [[ ! -d "$UPSTREAM/.git" ]] ||
   [[ "$(git -C "$UPSTREAM" remote get-url origin)" != "$REPOSITORY" ]] ||
   [[ "$(git -C "$UPSTREAM" rev-parse HEAD)" != "$REVISION" ]] ||
   [[ -n "$(git -C "$UPSTREAM" status --porcelain)" ]]; then
  printf '%s\n' '上游目录不完整、来源/版本不符或有本地改动；请人工检查 .runtime/quickpizza，脚本不会覆盖。' >&2
  exit 1
fi

# 明确使用官方文件，禁止额外 profile 和隐式 .env 改变启动集合。
export COMPOSE_PROFILES=""
export ALLOY_FILE_NAME=config.alloy
export DOCKER_SOCKET=/var/run/docker.sock
COMPOSE=(docker compose --project-name quickpizza-cnb
  --project-directory "$UPSTREAM" --env-file /dev/null
  -f "$UPSTREAM/compose.grafana-local-stack.monolithic.yaml"
  -f "$ROOT/compose.override.yaml")

# 客户端存在文件不代表 daemon 能挂载，启动后仍需在 CNB 核对加载情况。
for path in config.alloy prometheus.yaml tempo.yaml grafana; do
  if [[ ! -e "$UPSTREAM/deployments/docker-compose/grafana-local-stack/$path" ]]; then
    printf '缺少上游挂载源：%s\n' "$path" >&2
    exit 1
  fi
done
"${COMPOSE[@]}" config --quiet

case "$ACTION" in
  start)
    # 不启用 OBI；不执行压测、故障注入或数据卷删除。
    "${COMPOSE[@]}" up -d
    "${COMPOSE[@]}" ps -a
    printf '%s\n' \
      "上游版本：$REVISION" \
      '启动命令已完成，不代表服务健康或遥测已验证。' \
      'CNB 端口预览：3333（QuickPizza）、3000（Grafana，账号 admin）。' \
      '请限制预览访问权限，勿公开暴露。其他服务仅在 Compose 内部网络访问。' \
      '检查日志时注意脱敏，不要分享包含凭证的 compose config / inspect 输出。'
    ;;
  stop)
    "${COMPOSE[@]}" stop
    ;;
  status)
    "${COMPOSE[@]}" ps -a
    ;;
esac
