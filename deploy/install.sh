#!/usr/bin/env bash
set -euo pipefail

REPO="YoghurtGuy/openlistProxy"
BIN_NAME="mediastreamproxy"
BIN_PATH="/usr/local/bin/${BIN_NAME}"
SERVICE_NAME="mediastreamproxy"
SERVICE_FILE="/etc/systemd/system/${SERVICE_NAME}.service"
CONFIG_DIR="/etc/mediaproxy"
CONFIG_FILE="${CONFIG_DIR}/config.yaml"
SERVICE_USER="mediaproxy"
SERVICE_GROUP="mediaproxy"

# Defaults (also overridable via env vars in --non-interactive mode)
ACTION="install"
NON_INTERACTIVE=0
TARGET_VERSION=""
GITHUB_MIRROR="${GITHUB_MIRROR:-}"

LISTEN_ADDR="${LISTEN_ADDR:-:8080}"
PROXY_PREFIX="${PROXY_PREFIX:-/proxy}"
OPENLIST_URL="${OPENLIST_URL:-http://127.0.0.1:5244}"
OPENLIST_TOKEN="${OPENLIST_TOKEN:-}"
DISABLE_SIGN="${DISABLE_SIGN:-false}"
DEFAULT_ROUTING_MODE="${DEFAULT_ROUTING_MODE:-proxy}"
CACHE_MODE="${CACHE_MODE:-hybrid}"
CACHE_DIR="${CACHE_DIR:-/var/cache/mediaproxy}"
MAX_CACHE_SIZE="${MAX_CACHE_SIZE:-20GB}"
MAX_MEMORY_CACHE_SIZE="${MAX_MEMORY_CACHE_SIZE:-512MB}"
CHUNK_SIZE="${CHUNK_SIZE:-8MB}"
PREFETCH_WINDOW="${PREFETCH_WINDOW:-3}"
MAX_UPSTREAM_CONCURRENCY="${MAX_UPSTREAM_CONCURRENCY:-32}"
LOG_LEVEL="${LOG_LEVEL:-info}"

COLOR_RED='\033[0;31m'
COLOR_GREEN='\033[0;32m'
COLOR_YELLOW='\033[1;33m'
COLOR_BLUE='\033[0;34m'
COLOR_RESET='\033[0m'

log_info()  { printf "${COLOR_BLUE}[INFO]${COLOR_RESET} %s\n" "$*"; }
log_ok()    { printf "${COLOR_GREEN}[OK]${COLOR_RESET} %s\n" "$*"; }
log_warn()  { printf "${COLOR_YELLOW}[WARN]${COLOR_RESET} %s\n" "$*"; }
log_err()   { printf "${COLOR_RED}[ERR]${COLOR_RESET} %s\n" "$*" >&2; }

usage() {
  cat <<'EOF'
MediaStreamProxy 一键部署脚本 (Linux + systemd)

用法:
  install.sh [选项]

选项:
  -u, --update           仅更新二进制文件并重启服务，保留现有配置
      --uninstall        停止并卸载服务（可选清理配置与缓存目录）
      --version <tag>    指定安装版本标签 (例如 v0.1.0，默认获取最新 Release)
      --mirror <prefix>  GitHub 下载加速镜像前缀 (例如 https://ghfast.top/)
  -y, --non-interactive  非交互模式，直接使用默认值或环境变量配置
  -h, --help             显示帮助信息

非交互模式示例:
  OPENLIST_TOKEN="your-token" OPENLIST_URL="http://127.0.0.1:5244" \
    curl -fsSL https://raw.githubusercontent.com/YoghurtGuy/openlistProxy/main/deploy/install.sh | \
    sudo -E bash -s -- -y
EOF
}

parse_args() {
  while [ $# -gt 0 ]; do
    case "$1" in
      -u|--update)
        ACTION="update"
        shift
        ;;
      --uninstall)
        ACTION="uninstall"
        shift
        ;;
      --version)
        [ $# -ge 2 ] || { log_err "--version 需要参数"; exit 1; }
        TARGET_VERSION="$2"
        shift 2
        ;;
      --mirror)
        [ $# -ge 2 ] || { log_err "--mirror 需要参数"; exit 1; }
        GITHUB_MIRROR="$2"
        shift 2
        ;;
      -y|--non-interactive)
        NON_INTERACTIVE=1
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        log_err "未知参数: $1"
        usage
        exit 1
        ;;
    esac
  done
}

require_root() {
  if [ "$(id -u)" -ne 0 ]; then
    log_err "请使用 root 权限或 sudo 运行此脚本"
    exit 1
  fi
}

require_cmd() {
  local missing=()
  for cmd in "$@"; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
      missing+=("$cmd")
    fi
  done
  if [ ${#missing[@]} -gt 0 ]; then
    log_err "缺少必要命令: ${missing[*]}，请先安装后重试"
    exit 1
  fi
}

has_tty() {
  [ "$NON_INTERACTIVE" -eq 0 ] && [ -r /dev/tty ] && [ -w /dev/tty ]
}

prompt_input() {
  local label="$1"
  local default_val="$2"
  local required="${3:-0}"
  local input=""

  if ! has_tty; then
    printf "%s" "$default_val"
    return 0
  fi

  while true; do
    if [ -n "$default_val" ]; then
      printf "%s [默认: %s]: " "$label" "$default_val" >/dev/tty
    else
      printf "%s: " "$label" >/dev/tty
    fi
    IFS= read -r input </dev/tty || input=""
    input="$(printf "%s" "$input" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
    if [ -z "$input" ]; then
      input="$default_val"
    fi
    if [ "$required" -eq 1 ] && [ -z "$input" ]; then
      printf "${COLOR_YELLOW}该项不能为空，请重新输入。${COLOR_RESET}\n" >/dev/tty
      continue
    fi
    printf "%s" "$input"
    return 0
  done
}

prompt_yes_no() {
  local label="$1"
  local default_yn="$2" # y or n
  local hint="[y/N]"
  if [ "$default_yn" = "y" ]; then
    hint="[Y/n]"
  fi

  if ! has_tty; then
    [ "$default_yn" = "y" ]
    return $?
  fi

  while true; do
    printf "%s %s: " "$label" "$hint" >/dev/tty
    local ans=""
    IFS= read -r ans </dev/tty || ans=""
    ans="$(printf "%s" "$ans" | tr '[:upper:]' '[:lower:]')"
    if [ -z "$ans" ]; then
      ans="$default_yn"
    fi
    case "$ans" in
      y|yes) return 0 ;;
      n|no)  return 1 ;;
      *) printf "请输入 y 或 n。\n" >/dev/tty ;;
    esac
  done
}

prompt_choice() {
  local label="$1"
  local default_num="$2"
  shift 2
  local options=("$@")

  if ! has_tty; then
    printf "%s" "$default_num"
    return 0
  fi

  printf "%s\n" "$label" >/dev/tty
  local idx=1
  for opt in "${options[@]}"; do
    printf "  %d) %s\n" "$idx" "$opt" >/dev/tty
    idx=$((idx + 1))
  done

  while true; do
    printf "请选择 [1-%d, 默认 %s]: " "${#options[@]}" "$default_num" >/dev/tty
    local choice=""
    IFS= read -r choice </dev/tty || choice=""
    if [ -z "$choice" ]; then
      choice="$default_num"
    fi
    if [[ "$choice" =~ ^[0-9]+$ ]] && [ "$choice" -ge 1 ] && [ "$choice" -le "${#options[@]}" ]; then
      printf "%s" "$choice"
      return 0
    fi
    printf "无效选择，请输入 1 到 %d 之间的数字。\n" "${#options[@]}" >/dev/tty
  done
}

yaml_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  printf "%s" "$s"
}

detect_arch() {
  local machine
  machine="$(uname -m)"
  case "$machine" in
    x86_64|amd64)
      echo "linux_amd64"
      ;;
    aarch64|arm64)
      echo "linux_arm64"
      ;;
    armv7l|armv7|armhf)
      echo "linux_armv7"
      ;;
    *)
      log_err "暂不支持的 CPU 架构: ${machine} (支持 x86_64/amd64, aarch64/arm64, armv7)"
      exit 1
      ;;
  esac
}

normalize_mirror() {
  local m="$1"
  if [ -z "$m" ]; then
    echo ""
    return
  fi
  case "$m" in
    */) echo "$m" ;;
    *)  echo "${m}/" ;;
  esac
}

resolve_version() {
  if [ -n "$TARGET_VERSION" ]; then
    echo "$TARGET_VERSION"
    return 0
  fi

  local api_url="https://api.github.com/repos/${REPO}/releases/latest"
  log_info "正在查询最新版本 (${REPO})..." >&2
  local json=""
  json="$(curl -fsSL --connect-timeout 10 --max-time 20 "$api_url")" || {
    log_err "无法从 GitHub API 获取最新版本信息，请检查网络或使用 --version / --mirror 参数"
    exit 1
  }

  local tag=""
  tag="$(printf "%s" "$json" | sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$tag" ]; then
    log_err "未能解析最新 Release 标签，请使用 --version 手动指定 (如 v0.1.0)"
    exit 1
  fi
  echo "$tag"
}

TMP_DIR=""

cleanup_tmp() {
  if [ -n "${TMP_DIR:-}" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}

trap cleanup_tmp EXIT

download_and_install_binary() {
  local version="$1"
  local arch_label="$2"
  local mirror
  mirror="$(normalize_mirror "$GITHUB_MIRROR")"

  local archive_name="${BIN_NAME}_${version}_${arch_label}.tar.gz"
  local base_url="https://github.com/${REPO}/releases/download/${version}"
  local archive_url="${mirror}${base_url}/${archive_name}"
  local checksums_url="${mirror}${base_url}/checksums.txt"

  TMP_DIR="$(mktemp -d)"
  local tmp_dir="$TMP_DIR"

  log_info "正在下载 ${archive_name}..."
  curl -fL --retry 3 --connect-timeout 15 --progress-bar "$archive_url" -o "${tmp_dir}/${archive_name}"

  log_info "正在校验 SHA256..."
  if curl -fsSL --retry 2 --connect-timeout 10 "$checksums_url" -o "${tmp_dir}/checksums.txt"; then
    local expected_sum actual_sum
    expected_sum="$(grep -F "  ${archive_name}" "${tmp_dir}/checksums.txt" | awk '{print $1}' | head -n 1 || true)"
    if [ -n "$expected_sum" ]; then
      if command -v sha256sum >/dev/null 2>&1; then
        actual_sum="$(sha256sum "${tmp_dir}/${archive_name}" | awk '{print $1}')"
      elif command -v shasum >/dev/null 2>&1; then
        actual_sum="$(shasum -a 256 "${tmp_dir}/${archive_name}" | awk '{print $1}')"
      else
        actual_sum="$expected_sum"
        log_warn "系统缺少 sha256sum/shasum，跳过校验"
      fi
      if [ "$expected_sum" != "$actual_sum" ]; then
        log_err "SHA256 校验失败: 期望 ${expected_sum}, 实际 ${actual_sum}"
        exit 1
      fi
      log_ok "SHA256 校验通过"
    else
      log_warn "checksums.txt 中未找到 ${archive_name}，跳过校验"
    fi
  else
    log_warn "无法下载 checksums.txt，跳过校验"
  fi

  tar -xzf "${tmp_dir}/${archive_name}" -C "${tmp_dir}"
  if [ ! -f "${tmp_dir}/${BIN_NAME}" ]; then
    log_err "压缩包中未找到二进制文件 ${BIN_NAME}"
    exit 1
  fi

  install -m 0755 "${tmp_dir}/${BIN_NAME}" "${BIN_PATH}"
  log_ok "已安装二进制到 ${BIN_PATH} ($("${BIN_PATH}" -version 2>/dev/null || echo "$version"))"
}

interactive_config_wizard() {
  printf "\n======================================================\n" >/dev/tty
  printf "  MediaStreamProxy 交互式配置向导\n" >/dev/tty
  printf "======================================================\n\n" >/dev/tty

  if [ -z "$GITHUB_MIRROR" ]; then
    GITHUB_MIRROR="$(prompt_input "GitHub 下载加速镜像前缀（直接回车跳过，示例: https://ghfast.top/）" "")"
  fi

  LISTEN_ADDR="$(prompt_input "1. 服务监听地址 (server.listen_addr)" "$LISTEN_ADDR")"
  PROXY_PREFIX="$(prompt_input "2. 代理路径前缀 (server.proxy_prefix)" "$PROXY_PREFIX")"

  OPENLIST_URL="$(prompt_input "3. OpenList 服务地址 (openlist.url)" "$OPENLIST_URL" 1)"

  if prompt_yes_no "4. 是否启用请求签名校验 (建议开启，仅纯内网调试可关闭)" "y"; then
    DISABLE_SIGN="false"
    OPENLIST_TOKEN="$(prompt_input "5. OpenList 管理员 Token (openlist.token，用于 /api/fs/link 与验签)" "$OPENLIST_TOKEN" 1)"
  else
    DISABLE_SIGN="true"
    OPENLIST_TOKEN="$(prompt_input "5. OpenList 管理员 Token (用于调用 /api/fs/link)" "$OPENLIST_TOKEN" 1)"
  fi

  local route_choice
  route_choice="$(prompt_choice "6. 选择默认分流模式 (routing.default_mode):" "1" \
    "proxy  - 分片缓存 + 滑动窗口预取 (推荐用于中国大陆访问 GD/OneDrive)" \
    "direct - 302 直连重定向 (仅用于海外直连或配合路径/域名规则)")"
  if [ "$route_choice" = "2" ]; then
    DEFAULT_ROUTING_MODE="direct"
  else
    DEFAULT_ROUTING_MODE="proxy"
  fi

  local cache_choice
  cache_choice="$(prompt_choice "7. 选择缓存存储模式 (cache.mode):" "1" \
    "hybrid - 内存 L1 + NVMe/磁盘 L2 混合缓存 (推荐)" \
    "disk   - 仅磁盘分片缓存" \
    "memory - 仅内存分片缓存")"
  case "$cache_choice" in
    2) CACHE_MODE="disk" ;;
    3) CACHE_MODE="memory" ;;
    *) CACHE_MODE="hybrid" ;;
  esac

  if [ "$CACHE_MODE" = "disk" ] || [ "$CACHE_MODE" = "hybrid" ]; then
    CACHE_DIR="$(prompt_input "8. 磁盘缓存目录 (cache.dir)" "$CACHE_DIR" 1)"
    MAX_CACHE_SIZE="$(prompt_input "9. 磁盘缓存上限 (cache.max_size，如 20GB)" "$MAX_CACHE_SIZE" 1)"
  fi
  if [ "$CACHE_MODE" = "memory" ] || [ "$CACHE_MODE" = "hybrid" ]; then
    MAX_MEMORY_CACHE_SIZE="$(prompt_input "10. 内存缓存上限 (cache.max_memory_size，如 512MB)" "$MAX_MEMORY_CACHE_SIZE" 1)"
  fi

  CHUNK_SIZE="$(prompt_input "11. 固定分片大小 (chunk.size，推荐 8MB 或 16MB)" "$CHUNK_SIZE" 1)"
  PREFETCH_WINDOW="$(prompt_input "12. 滑动窗口后台预取分片数 (chunk.prefetch_window，如 3)" "$PREFETCH_WINDOW" 1)"
  MAX_UPSTREAM_CONCURRENCY="$(prompt_input "13. 全局最大上游回源并发数 (upstream.max_concurrency)" "$MAX_UPSTREAM_CONCURRENCY" 1)"
  LOG_LEVEL="$(prompt_input "14. 日志级别 (debug/info/warn/error)" "$LOG_LEVEL" 1)"

  printf -- "\n------------------ 配置摘要确认 ------------------\n" >/dev/tty
  printf "  监听地址         : %s\n" "$LISTEN_ADDR" >/dev/tty
  printf "  代理前缀         : %s\n" "$PROXY_PREFIX" >/dev/tty
  printf "  OpenList 地址    : %s\n" "$OPENLIST_URL" >/dev/tty
  printf "  关闭验签         : %s\n" "$DISABLE_SIGN" >/dev/tty
  printf "  默认路由模式     : %s\n" "$DEFAULT_ROUTING_MODE" >/dev/tty
  printf "  缓存模式         : %s\n" "$CACHE_MODE" >/dev/tty
  if [ "$CACHE_MODE" != "memory" ]; then
    printf "  磁盘缓存目录/上限: %s (%s)\n" "$CACHE_DIR" "$MAX_CACHE_SIZE" >/dev/tty
  fi
  if [ "$CACHE_MODE" != "disk" ]; then
    printf "  内存缓存上限     : %s\n" "$MAX_MEMORY_CACHE_SIZE" >/dev/tty
  fi
  printf "  分片大小 / 预取  : %s / 窗口 %s\n" "$CHUNK_SIZE" "$PREFETCH_WINDOW" >/dev/tty
  printf "  最大回源并发     : %s\n" "$MAX_UPSTREAM_CONCURRENCY" >/dev/tty
  printf -- "--------------------------------------------------\n\n" >/dev/tty

  if ! prompt_yes_no "确认以上配置并开始安装?" "y"; then
    log_warn "已取消部署。"
    exit 0
  fi
}

ensure_service_user() {
  if ! getent group "$SERVICE_GROUP" >/dev/null 2>&1; then
    groupadd --system "$SERVICE_GROUP"
  fi
  if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
    local nologin_shell="/usr/sbin/nologin"
    if [ ! -x "$nologin_shell" ]; then
      nologin_shell="/sbin/nologin"
    fi
    if [ ! -x "$nologin_shell" ]; then
      nologin_shell="/bin/false"
    fi
    useradd --system --gid "$SERVICE_GROUP" --home-dir /nonexistent --no-create-home --shell "$nologin_shell" "$SERVICE_USER"
    log_ok "已创建系统用户 ${SERVICE_USER}"
  fi
}

write_config_file() {
  mkdir -p "$CONFIG_DIR"
  cat > "$CONFIG_FILE" <<EOF
server:
  listen_addr: "$(yaml_escape "$LISTEN_ADDR")"
  proxy_prefix: "$(yaml_escape "$PROXY_PREFIX")"
  allow_root_proxy: true
  read_header_timeout: "15s"
  idle_timeout: "120s"
  shutdown_timeout: "30s"

openlist:
  url: "$(yaml_escape "$OPENLIST_URL")"
  token: "$(yaml_escape "$OPENLIST_TOKEN")"
  sign_secret: ""
  disable_sign: ${DISABLE_SIGN}
  link_cache_ttl: "4m"
  request_timeout: "15s"

routing:
  default_mode: "$(yaml_escape "$DEFAULT_ROUTING_MODE")"
  allow_query_override: true
  proxy_paths: []
  direct_paths: []
  proxy_domains:
    - "googleapis.com"
    - "googleusercontent.com"
    - "sharepoint.com"
    - "1drv.com"
    - "onedrive.com"
    - "live.com"
  direct_domains: []
  direct_countries: []
  country_header: "CF-IPCountry"
  force_direct_with_headers: false

cache:
  mode: "$(yaml_escape "$CACHE_MODE")"
  dir: "$(yaml_escape "$CACHE_DIR")"
  max_size: "$(yaml_escape "$MAX_CACHE_SIZE")"
  max_memory_size: "$(yaml_escape "$MAX_MEMORY_CACHE_SIZE")"
  ttl: "24h"
  sweep_interval: "5m"

chunk:
  size: "$(yaml_escape "$CHUNK_SIZE")"
  prefetch_window: ${PREFETCH_WINDOW}
  prefetch_concurrency: 8
  prefetch_per_file_concurrency: 2
  prefetch_queue_size: 256
  detach_on_client_cancel: true

upstream:
  max_concurrency: ${MAX_UPSTREAM_CONCURRENCY}
  max_idle_conns: 200
  max_idle_conns_per_host: 64
  dial_timeout: "10s"
  tls_handshake_timeout: "10s"
  response_header_timeout: "30s"
  chunk_timeout: "5m"
  max_retries: 3
  retry_base_delay: "500ms"
  retry_max_delay: "10s"
  user_agent: "MediaStreamProxy/1.0"

log:
  level: "$(yaml_escape "$LOG_LEVEL")"
  format: "text"
EOF
  chown root:"$SERVICE_GROUP" "$CONFIG_FILE"
  chmod 0640 "$CONFIG_FILE"
  log_ok "已写入配置文件 ${CONFIG_FILE}"
}

ensure_cache_dir() {
  local dir_from_cfg="$CACHE_DIR"
  if [ -f "$CONFIG_FILE" ]; then
    local parsed_dir
    parsed_dir="$(sed -n 's/^[[:space:]]*dir:[[:space:]]*"\?\([^"#]*\)"\?/\1/p' "$CONFIG_FILE" | head -n 1 | xargs || true)"
    if [ -n "$parsed_dir" ]; then
      dir_from_cfg="$parsed_dir"
    fi
  fi
  CACHE_DIR="$dir_from_cfg"
  if [ -n "$CACHE_DIR" ]; then
    mkdir -p "$CACHE_DIR"
    chown -R "${SERVICE_USER}:${SERVICE_GROUP}" "$CACHE_DIR"
  fi
}

write_systemd_service() {
  local rw_line=""
  if [ -n "$CACHE_DIR" ]; then
    rw_line="ReadWritePaths=${CACHE_DIR}"
  fi

  cat > "$SERVICE_FILE" <<EOF
[Unit]
Description=MediaStreamProxy - High-Concurrency Slice & Prefetch Gateway for OpenList/Emby
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_GROUP}
ExecStart=${BIN_PATH} -config ${CONFIG_FILE}
Restart=on-failure
RestartSec=3s
TimeoutStopSec=35s
LimitNOFILE=65536

NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
${rw_line}

[Install]
WantedBy=multi-user.target
EOF
  chmod 0644 "$SERVICE_FILE"
  log_ok "已写入 systemd 服务单元 ${SERVICE_FILE}"
}

start_and_verify_service() {
  systemctl daemon-reload
  systemctl enable "$SERVICE_NAME" >/dev/null
  systemctl restart "$SERVICE_NAME"

  sleep 1
  if systemctl is-active --quiet "$SERVICE_NAME"; then
    log_ok "systemd 服务 ${SERVICE_NAME} 已启动并处于运行状态"
  else
    log_err "systemd 服务启动失败，最近日志如下："
    journalctl -u "$SERVICE_NAME" -n 30 --no-pager >&2 || true
    exit 1
  fi

  local port_or_addr="$LISTEN_ADDR"
  if [ -f "$CONFIG_FILE" ]; then
    local cfg_addr
    cfg_addr="$(sed -n 's/^[[:space:]]*listen_addr:[[:space:]]*"\?\([^"#]*\)"\?/\1/p' "$CONFIG_FILE" | head -n 1 | xargs || true)"
    if [ -n "$cfg_addr" ]; then
      port_or_addr="$cfg_addr"
    fi
  fi

  local health_url=""
  case "$port_or_addr" in
    :*)       health_url="http://127.0.0.1${port_or_addr}/healthz" ;;
    0.0.0.0:*) health_url="http://127.0.0.1:${port_or_addr#0.0.0.0:}/healthz" ;;
    *)        health_url="http://${port_or_addr}/healthz" ;;
  esac

  if curl -fsS --max-time 3 "$health_url" >/dev/null 2>&1; then
    log_ok "健康检查通过: ${health_url}"
  else
    log_warn "健康检查暂未响应 (${health_url})，请使用 journalctl -u ${SERVICE_NAME} -f 查看日志"
  fi
}

do_uninstall() {
  log_info "正在卸载 ${SERVICE_NAME}..."
  if command -v systemctl >/dev/null 2>&1; then
    systemctl stop "$SERVICE_NAME" 2>/dev/null || true
    systemctl disable "$SERVICE_NAME" 2>/dev/null || true
  fi
  rm -f "$SERVICE_FILE"
  if command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
  fi
  rm -f "$BIN_PATH"
  log_ok "已移除服务单元与二进制程序"

  if [ -d "$CONFIG_DIR" ]; then
    if prompt_yes_no "是否同时删除配置目录 ${CONFIG_DIR}?" "n"; then
      rm -rf "$CONFIG_DIR"
      log_ok "已删除配置目录 ${CONFIG_DIR}"
    fi
  fi

  if [ -d "$CACHE_DIR" ]; then
    if prompt_yes_no "是否同时删除缓存目录 ${CACHE_DIR}?" "n"; then
      rm -rf "$CACHE_DIR"
      log_ok "已删除缓存目录 ${CACHE_DIR}"
    fi
  fi

  log_ok "卸载完成"
}

print_summary() {
  local example_host="http://<你的服务器IP或域名>${LISTEN_ADDR}"
  case "$LISTEN_ADDR" in
    :*) example_host="http://<你的服务器IP或域名>${LISTEN_ADDR}" ;;
    *)  example_host="http://${LISTEN_ADDR}" ;;
  esac

  printf "\n======================================================\n"
  printf "${COLOR_GREEN}MediaStreamProxy 部署成功！${COLOR_RESET}\n"
  printf "======================================================\n"
  printf "  配置文件      : %s\n" "$CONFIG_FILE"
  printf "  服务文件      : %s\n" "$SERVICE_FILE"
  printf "  查看状态      : systemctl status %s\n" "$SERVICE_NAME"
  printf "  查看日志      : journalctl -u %s -f\n" "$SERVICE_NAME"
  printf "  重启服务      : systemctl restart %s\n" "$SERVICE_NAME"
  printf "  更新版本      : curl -fsSL https://raw.githubusercontent.com/%s/main/deploy/install.sh | sudo bash -s -- --update\n" "$REPO"
  printf "\nOpenList 后台联动提示：\n"
  printf "  在 OpenList 存储设置 -> 下载代理 URL (DownProxyURL) 中填入:\n"
  printf "    %s%s\n" "$example_host" "$PROXY_PREFIX"
  printf "======================================================\n"
}

main() {
  parse_args "$@"
  require_root
  require_cmd curl tar systemctl

  if [ "$ACTION" = "uninstall" ]; then
    do_uninstall
    exit 0
  fi

  local arch_label
  arch_label="$(detect_arch)"

  if [ "$ACTION" = "update" ]; then
    if [ ! -f "$CONFIG_FILE" ]; then
      log_warn "未检测到现有配置文件 ${CONFIG_FILE}，将转为全新安装模式"
      ACTION="install"
    fi
  fi

  if [ "$ACTION" = "install" ]; then
    local write_cfg=1
    if [ -f "$CONFIG_FILE" ] && has_tty; then
      if prompt_yes_no "检测到已存在配置文件 ${CONFIG_FILE}，是否保留现有配置?" "y"; then
        write_cfg=0
      fi
    fi

    if [ "$write_cfg" -eq 1 ]; then
      if has_tty; then
        interactive_config_wizard
      else
        if [ "$DISABLE_SIGN" != "true" ] && [ -z "$OPENLIST_TOKEN" ]; then
          log_err "非交互模式下必须通过环境变量提供 OPENLIST_TOKEN (或设置 DISABLE_SIGN=true)"
          exit 1
        fi
      fi
    fi

    local version
    version="$(resolve_version)"
    ensure_service_user
    download_and_install_binary "$version" "$arch_label"
    if [ "$write_cfg" -eq 1 ]; then
      write_config_file
    fi
    ensure_cache_dir
    write_systemd_service
    start_and_verify_service
    print_summary
  else
    # --update mode
    if [ -z "$GITHUB_MIRROR" ] && has_tty; then
      GITHUB_MIRROR="$(prompt_input "GitHub 下载加速镜像前缀（直接回车跳过）" "")"
    fi
    local version
    version="$(resolve_version)"
    ensure_service_user
    download_and_install_binary "$version" "$arch_label"
    ensure_cache_dir
    write_systemd_service
    start_and_verify_service
    log_ok "升级完成 (${version})，已保留原配置 ${CONFIG_FILE}"
  fi
}

main "$@"
