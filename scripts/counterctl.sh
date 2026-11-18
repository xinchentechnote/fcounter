#!/bin/sh
# counter-app 进程控制：start / stop / restart / status / reload / logs / run
#
# 建立在 counter-app 的运行约定上（counter-app/src/main.rs、shutdown.rs）：
#   就绪：stdout 打印一行「counter-app M4 启动：ingress <addr>」，之后 stdout 静默
#   日志：stderr（恢复摘要 / 周期统计 / 风控结果 / 运行总结）
#   停机：SIGTERM 或 SIGINT → 逐级排空 → 「==== M4 运行总结 ====」。热线程为忙轮询
#         设计，超时须 SIGKILL 兜底（可能丢失 ≤ wal.flush_interval_ms 的未刷盘记录）
#   热更：SIGUSR1 → 重载风控规则包，结果打「[risk] 规则热更成功 / 失败 / 超时」
#   配置：解析或读取失败时 app 直接退出（fail-fast，不带病运行）；未知 CLI 参数同。
#         本脚本对 stderr 的配置错误扫描为旧版二进制（回退默认值）兜底
#   路径：配置内相对路径（如 wal.path = data/counter.wal）以进程 cwd 为基准，
#         本脚本统一 cd 到 COUNTER_HOME 再拉起
#
# 用法：scripts/counterctl.sh <start|stop|restart|status|reload|logs|run> [--config <file>]
#   run    前台运行（交给 systemd / supervisor / 容器托管；exec 替换 shell，信号直达进程）
#   status 退出码：0 运行中，3 未运行（LSB 约定）
#
# 环境变量（均可缺省）：
#   COUNTER_HOME    工作目录，默认本仓根
#   COUNTER_BIN     二进制，默认 $COUNTER_HOME/target/release/counter-app
#   COUNTER_CONF    配置文件，默认 $COUNTER_HOME/configs/counter.conf（--config 优先）
#   COUNTER_RUN     运行目录（pid + 日志），默认 $COUNTER_HOME/run
#   START_TIMEOUT   就绪等待秒数，默认 30（WAL 重演量大时调高）
#   STOP_TIMEOUT    优雅停机等待秒数，默认 10，超时 SIGKILL
set -eu

HOME_DIR=$(cd "${COUNTER_HOME:-$(dirname "$0")/..}" && pwd)
BIN=${COUNTER_BIN:-$HOME_DIR/target/release/counter-app}
CONF=${COUNTER_CONF:-$HOME_DIR/configs/counter.conf}
RUN_DIR=${COUNTER_RUN:-$HOME_DIR/run}
START_TIMEOUT=${START_TIMEOUT:-30}
STOP_TIMEOUT=${STOP_TIMEOUT:-10}
PIDFILE=$RUN_DIR/counter.pid
OUT=$RUN_DIR/counter.out   # stdout：仅就绪行，每次启动截断
ERR=$RUN_DIR/counter.err   # stderr：运行日志，追加（跨重启保留；配合 logrotate copytruncate）

usage() {
    cat <<'EOF'
用法：counterctl.sh <start|stop|restart|status|reload|logs|run> [--config <file>]
  start    后台拉起并等待就绪（配置错误 / 启动即退出 → 失败）
  stop     SIGTERM 优雅停机，超时 SIGKILL 兜底
  restart  stop + start
  status   运行状态（退出码 0 运行中 / 3 未运行）
  reload   SIGUSR1 热更风控规则包并回显结果
  logs     跟踪运行日志（stderr）
  run      前台运行（systemd / supervisor / 容器）
环境变量：COUNTER_HOME COUNTER_BIN COUNTER_CONF COUNTER_RUN START_TIMEOUT STOP_TIMEOUT
EOF
}

die() { echo "counterctl: $*" >&2; exit 1; }
log() { echo "counterctl: $*"; }
pid_alive() { kill -0 "$1" 2>/dev/null; }

# 输出存活 pid；pidfile 陈旧（进程已不在）则顺手清理并返回 1
running_pid() {
    pid=$(cat "$PIDFILE" 2>/dev/null || true)
    if [ -n "$pid" ] && pid_alive "$pid"; then
        echo "$pid"
        return 0
    fi
    [ -n "$pid" ] && rm -f "$PIDFILE"
    return 1
}

# conf_value <section> <key>：读 INI 子集配置项（去注释与首尾空白）
conf_value() {
    awk -v sec="$1" -v key="$2" '
        /^[[:space:]]*#/ { next }
        /^[[:space:]]*\[/ { cur = $0; gsub(/^[[:space:]]*\[|\][[:space:]]*$/, "", cur); next }
        cur == sec && index($0, "=") {
            k = $0; sub(/=.*$/, "", k); gsub(/^[[:space:]]+|[[:space:]]+$/, "", k)
            if (k == key) {
                v = $0; sub(/^[^=]*=/, "", v); sub(/#.*$/, "", v)
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", v); print v; exit
            }
        }' "$CONF"
}

# 日志文件当前行数（stop/start/reload 只看本次动作之后新增的行）
line_count() { [ -f "$1" ] && wc -l <"$1" | tr -d ' ' || echo 0; }
new_lines() { tail -n +"$(($2 + 1))" "$1" 2>/dev/null; }

check_prereq() {
    [ -x "$BIN" ] || die "二进制不存在或不可执行：${BIN}（先 cargo build --release -p counter-app，或以 COUNTER_BIN 指定）"
    [ -f "$CONF" ] || die "配置不存在：${CONF}（可 cp configs/counter.conf.example configs/counter.conf 后按环境修改，或 --config 指定）"
    # WAL 父目录：app 不负责创建
    wal=$(conf_value wal path)
    [ -n "$wal" ] || wal=data/counter.wal
    case $wal in
        /*) mkdir -p "$(dirname "$wal")" ;;
        *)  mkdir -p "$HOME_DIR/$(dirname "$wal")" ;;
    esac
}

cmd_start() {
    check_prereq
    if pid=$(running_pid); then
        log "已在运行（pid ${pid}）"
        return 0
    fi
    mkdir -p "$RUN_DIR"
    printf '\n===== %s counterctl start  conf=%s =====\n' "$(date '+%F %T')" "$CONF" >>"$ERR"
    base=$(line_count "$ERR")
    : >"$OUT"
    (
        cd "$HOME_DIR"
        nohup "$BIN" --config "$CONF" </dev/null >"$OUT" 2>>"$ERR" &
        echo $! >"$PIDFILE"
    )
    pid=$(cat "$PIDFILE")

    i=0
    limit=$((START_TIMEOUT * 10))
    while [ "$i" -lt "$limit" ]; do
        if ! pid_alive "$pid"; then
            rm -f "$PIDFILE"
            echo "counterctl: 进程启动后即退出（fail-fast），stderr 末尾：" >&2
            new_lines "$ERR" "$base" | tail -n 15 >&2
            exit 1
        fi
        if new_lines "$ERR" "$base" | grep -q "配置解析错误\|配置读取失败"; then
            kill "$pid" 2>/dev/null || true
            sleep 0.5
            kill -9 "$pid" 2>/dev/null || true
            rm -f "$PIDFILE"
            echo "counterctl: 配置有误（旧版 app 会回退默认值带病运行），已终止：" >&2
            new_lines "$ERR" "$base" | grep "配置解析错误\|配置读取失败" >&2
            exit 1
        fi
        if grep -q "M4 启动" "$OUT"; then
            addr=$(sed -n 's/.*ingress //p' "$OUT" | head -n 1)
            log "已启动（pid ${pid}，ingress ${addr}）；日志：$ERR"
            return 0
        fi
        sleep 0.1
        i=$((i + 1))
    done
    echo "counterctl: ${START_TIMEOUT}s 内未就绪，进程 ${pid} 仍在运行（大 WAL 重演可能较慢——status/logs 观察，或调高 START_TIMEOUT）" >&2
    exit 1
}

cmd_stop() {
    if ! pid=$(running_pid); then
        log "未运行"
        return 0
    fi
    base=$(line_count "$ERR")
    kill -TERM "$pid" 2>/dev/null || true
    i=0
    limit=$((STOP_TIMEOUT * 10))
    while [ "$i" -lt "$limit" ] && pid_alive "$pid"; do
        sleep 0.1
        i=$((i + 1))
    done
    if pid_alive "$pid"; then
        kill -9 "$pid" 2>/dev/null || true
        while pid_alive "$pid"; do sleep 0.1; done
        rm -f "$PIDFILE"
        log "警告：${STOP_TIMEOUT}s 内未优雅退出，已 SIGKILL（≤ wal.flush_interval_ms 的未刷盘记录可能丢失）"
        return 0
    fi
    rm -f "$PIDFILE"
    if new_lines "$ERR" "$base" | grep -q "M4 运行总结"; then
        log "已优雅停机（pid ${pid}）"
    else
        log "已停止（pid ${pid}），但未见运行总结——请检查 $ERR"
    fi
}

cmd_status() {
    if ! pid=$(running_pid); then
        log "未运行"
        return 3
    fi
    since=$(ps -o lstart= -p "$pid" 2>/dev/null | sed 's/^ *//')
    up=$(ps -o etime= -p "$pid" 2>/dev/null | tr -d ' ')
    addr=$(sed -n 's/.*ingress //p' "$OUT" 2>/dev/null | head -n 1)
    last=$(grep '^\[ *[0-9.]*s\]' "$ERR" 2>/dev/null | tail -n 1 || true)
    log "运行中（pid ${pid}，启动于 ${since}，已运行 ${up}）"
    log "ingress ${addr:-?}；配置 ${CONF}；日志 ${ERR}"
    [ -n "$last" ] && log "最近统计 ${last}"
    return 0
}

cmd_reload() {
    if ! pid=$(running_pid); then
        die "未运行"
    fi
    mode=$(conf_value risk mode)
    [ "${mode:-off}" = "off" ] && log "提示：配置 risk.mode=off，热更为空操作"
    base=$(line_count "$ERR")
    kill -USR1 "$pid"
    i=0
    while [ "$i" -lt 60 ]; do   # app 侧 core 应答超时 5s，这里多留 1s
        line=$(new_lines "$ERR" "$base" | grep "热更" | head -n 1 || true)
        if [ -n "$line" ]; then
            log "$line"
            case $line in
                *成功*) return 0 ;;
                *) return 1 ;;
            esac
        fi
        sleep 0.1
        i=$((i + 1))
    done
    log "已发送 SIGUSR1，6s 内未见热更应答日志"
    return 1
}

cmd_logs() {
    [ -f "$ERR" ] || die "尚无日志：$ERR"
    exec tail -n 50 -f "$ERR"
}

cmd_run() {
    check_prereq
    cd "$HOME_DIR"
    exec "$BIN" --config "$CONF"
}

CMD=${1:-}
[ $# -gt 0 ] && shift
while [ $# -gt 0 ]; do
    case $1 in
        --config)
            [ $# -ge 2 ] || die "--config 需要参数"
            CONF=$2
            shift 2
            ;;
        *)
            echo "counterctl: 未知参数 $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done
case $CONF in /*) ;; *) CONF=$(cd "$(dirname "$CONF")" && pwd)/$(basename "$CONF") ;; esac

case $CMD in
    start)   cmd_start ;;
    stop)    cmd_stop ;;
    restart) cmd_stop; cmd_start ;;
    status)  cmd_status ;;
    reload)  cmd_reload ;;
    logs)    cmd_logs ;;
    run)     cmd_run ;;
    ""|-h|--help|help) usage ;;
    *) echo "counterctl: 未知命令 $CMD" >&2; usage >&2; exit 2 ;;
esac
