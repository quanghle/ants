#!/bin/sh
# Install a machine's user services: its nats-server (the leaf node from `ants leaf config`, or the hub on the hub
# machine), the ant daemon (`ants daemon --config`), on the hub the channel manager (`ants channel serve`) and the
# webhook ingress (`ants webhook serve`), on the machine holding the auth directory the signer (`ants signer`), the
# colony's keeper (`ants keeper`), for an uplink through a private Dev Tunnel `devtunnel connect` and, on the hub
# machine, `devtunnel host` of that tunnel, and for an uplink through the HTTPS fallback bridge `ants bridge connect`
# and, on the hub machine, `ants bridge serve`. launchd agents on macOS, systemd user units on Linux and WSL; templates
# in contrib/.
#
#   scripts/install-units.sh                         # install nats-server and the daemon and (re)start them
#   scripts/install-units.sh --devtunnel ants-hub    # and `devtunnel connect ants-hub` for nats-leaf://127.0.0.1:7422
#   scripts/install-units.sh --no-daemon --channel-manager ~/.config/ants/auth/channel-manager.creds   # on the hub
#   scripts/install-units.sh --webhook               # and `ants webhook serve` for ~/.ants/webhooks.toml
#   scripts/install-units.sh --signer                # with the auth directory, and `ants signer` for --config
#   scripts/install-units.sh --keeper-only ~/.config/ants/keeper.creds --no-tasks   # keeper only, no local NATS
#   scripts/install-units.sh --devtunnel-host ants-hub   # on the hub, and `devtunnel host ants-hub`
#   scripts/install-units.sh --bridge https://hub.example/bridge --bridge-token FILE   # and `ants bridge connect`
#   scripts/install-units.sh --no-daemon --bridge-serve --bridge-token FILE           # on the hub, `ants bridge serve`
#   scripts/install-units.sh --out DIR               # only write the filled-in units into DIR, for review
#   scripts/install-units.sh --colony work           # the units of the colony `work`, beside the machine's own
#   scripts/install-units.sh --managed-nats          # the daemon only; it runs nats-server from [nats_server]
#
# Options:  --ants PATH              node binary (default: ants-node on PATH; --node is an alias)
#           --ants-server PATH       service binary (default: ants-server on PATH; --server is an alias)
#           --nats-server PATH       nats-server binary (default: the one beside the ants binary, in ~/.ants/bin
#                                    or on PATH)
#           --nats-conf FILE         nats-server configuration (default: ~/.config/ants/leaf.conf)
#           --config FILE            daemon config file (default: ~/.ants/config.toml)
#           --colony NAME            install the daemon, nats-server, signer and keeper units of a second colony on
#                                    this machine, each colony served by a daemon of its own (docs/operations.md,
#                                    Several colonies on one machine): ants-daemon@NAME.service on Linux,
#                                    ants.daemon.NAME.plist on macOS, logging in ~/Library/Logs/ants/NAME; the
#                                    defaults become ~/.ants/colonies/NAME/config.toml for --config and
#                                    ~/.config/ants/colonies/NAME/leaf.conf for --nats-conf. NAME is a-z, 0-9, - and _,
#                                    starting with a letter or digit; the machine's other services (channel manager,
#                                    webhook, tunnels, bridge) take no colony
#           --managed-nats           no nats-server service: the daemon starts nats-server itself, from the
#                                    [nats_server] table of --config (see docs/config.md); not with --nats-conf,
#                                    --nats-server or --no-daemon. Refuses while an ants-nats service is installed
#                                    and prints the commands that remove it: two owners of one nats-server would
#                                    fight over its port, and removing a running service here would cut the bus
#           --no-daemon              no daemon service, on a machine without ants
#           --no-nats                no nats-server service or local configuration; for services using a remote bus
#           --channel-manager CREDS  also run the channel manager with CREDS, from `ants auth channel-manager`
#           --signer                 also keep `ants signer --config FILE` running, on the machine holding the auth
#                                    directory (see docs/config.md, Manager ants)
#           --server-service         also keep `ants-server serve --config FILE` running
#           --keeper CREDS           also keep `ants keeper` running with CREDS, from `ants auth keeper`: it answers
#                                    ants' task, team, trail and reactions requests, holding no account key
#           --keeper-only CREDS      install only the keeper, with --no-daemon --no-nats
#           --no-tasks               the standalone keeper leaves task changes to `ants-server serve`; needs --keeper
#           --devtunnel TUNNEL       also keep `devtunnel connect TUNNEL` running, for an uplink through that tunnel
#           --devtunnel-host TUNNEL  also keep `devtunnel host TUNNEL` running, on the hub machine
#           --devtunnel-bin PATH     devtunnel binary (default: devtunnel on PATH)
#           --devtunnel-token FILE   connect with the access token in FILE, read at each start, instead of the CLI
#                                    login (see docs/transport.md, Dev Tunnels)
#           --bridge URL             also keep `ants bridge connect URL` running, for an uplink through the HTTPS
#                                    fallback bridge (see docs/transport.md, HTTPS fallback bridge)
#           --bridge-serve           also keep `ants bridge serve` running, on the hub machine
#           --bridge-token FILE      the bridge's bearer token in FILE, read at each start, for either end
#           --bridge-proxy URL       connect through this HTTP CONNECT proxy, http://[user:password@]host:port
#           --bridge-ca FILE         connect trusting the PEM CA certificates in FILE (SSL_CERT_FILE)
#           --webhook                also keep `ants webhook serve` running (see docs/webhooks.md)
#           --webhook-config FILE    its config file (default: ~/.ants/webhooks.toml)
#           --out DIR                write the units into DIR; install and start nothing
#
# The daemon gets the PATH of this shell, so it finds the harness and configured tools. Logs: ~/Library/Logs/ants on
# macOS, rotated by the agent ants.logrotate (over 10 MiB, 5 gzipped copies kept), the journal on Linux
# (journalctl --user -u ants-daemon). Register shell completions with ants completions --install.
set -eu

die() {
    printf 'install-units: %s\n' "$*" >&2
    exit 1
}

# $1 as an absolute path.
absolute() {
    case "$1" in
    /*) printf '%s\n' "$1" ;;
    *) printf '%s/%s\n' "$(pwd)" "$1" ;;
    esac
}

# The nats-server bundled with ants: beside the node or service binary (its real path), else the one
# `ants setup` downloads into ~/.ants/bin, else on PATH.
find_nats_server() {
    bin=${ants:-${ants_server:-$(command -v ants-node || command -v ants-server || true)}}
    if [ -n "$bin" ]; then
        bin=$(realpath "$bin" 2>/dev/null || printf '%s\n' "$bin")
        if [ -x "$(dirname "$bin")/nats-server" ]; then
            printf '%s\n' "$(dirname "$bin")/nats-server"
            return
        fi
    fi
    if [ -x "$HOME/.ants/bin/nats-server" ]; then
        printf '%s\n' "$HOME/.ants/bin/nats-server"
        return
    fi
    command -v nats-server
}

root=$(cd "$(dirname "$0")/.." && pwd)
ants=
ants_server=
nats_server=
nats_conf=
nats_conf_given=
managed=
no_nats=
config=
config_given=
colony=
daemon=1
devtunnel=
tunnel=
host_tunnel=
token_file=
channel_creds=
signer=
server_service=
keeper_creds=
no_tasks=
bridge_url=
bridge_serve=
bridge_token=
bridge_proxy=
bridge_ca=
webhook=
webhook_config=$HOME/.ants/webhooks.toml
out=

while [ $# -gt 0 ]; do
    case "$1" in
    --ants|--node) ants=$2; shift 2 ;;
    --ants-server|--server) ants_server=$2; shift 2 ;;
    --nats-server) nats_server=$2; shift 2 ;;
    --nats-conf) nats_conf=$2; nats_conf_given=1; shift 2 ;;
    --managed-nats) managed=1; shift ;;
    --no-nats) no_nats=1; shift ;;
    --config) config=$2; config_given=1; shift 2 ;;
    --colony) colony=$2; shift 2 ;;
    --no-daemon) daemon=; shift ;;
    --channel-manager) channel_creds=$2; shift 2 ;;
    --signer) signer=1; shift ;;
    --server-service) server_service=1; shift ;;
    --keeper) keeper_creds=$2; shift 2 ;;
    --keeper-only) keeper_creds=$2; daemon=; no_nats=1; shift 2 ;;
    --no-tasks) no_tasks=1; shift ;;
    --devtunnel) tunnel=$2; shift 2 ;;
    --devtunnel-host) host_tunnel=$2; shift 2 ;;
    --devtunnel-bin) devtunnel=$2; shift 2 ;;
    --devtunnel-token) token_file=$2; shift 2 ;;
    --bridge) bridge_url=$2; shift 2 ;;
    --bridge-serve) bridge_serve=1; shift ;;
    --bridge-token) bridge_token=$2; shift 2 ;;
    --bridge-proxy) bridge_proxy=$2; shift 2 ;;
    --bridge-ca) bridge_ca=$2; shift 2 ;;
    --webhook) webhook=1; shift ;;
    --webhook-config) webhook_config=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    -h | --help) sed -n '2,/^set -eu/{ /^set -eu/d; p; }' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown argument: $1" ;;
    esac
done

if [ -n "$colony" ]; then
    # Shell ranges follow the locale and can include uppercase or accented letters on macOS.
    case "$colony" in
    [abcdefghijklmnopqrstuvwxyz0123456789]*) ;;
    *) die "--colony $colony: a colony's name starts with a letter or digit" ;;
    esac
    case "$colony" in
    *[!abcdefghijklmnopqrstuvwxyz0123456789_-]*) die "--colony $colony: a colony's name takes only a-z, 0-9, - and _" ;;
    esac
    [ ${#colony} -le 63 ] || die "--colony: a colony's name takes at most 63 characters"
    [ -z "$channel_creds$webhook$tunnel$host_tunnel$bridge_url$bridge_serve$server_service" ] ||
        die "--colony: the channel manager, webhook, tunnels and bridge are the machine's services; install them without --colony"
    [ -n "$nats_conf" ] || nats_conf=$HOME/.config/ants/colonies/$colony/leaf.conf
    [ -n "$config" ] || config=$HOME/.ants/colonies/$colony/config.toml
fi
[ -n "$nats_conf" ] || nats_conf=$HOME/.config/ants/leaf.conf
[ -n "$config" ] || config=$HOME/.ants/config.toml
[ -z "$no_tasks" ] || [ -n "$keeper_creds" ] || die "--no-tasks needs --keeper CREDS or --keeper-only CREDS"
if [ -n "$no_nats" ]; then
    [ -z "$managed" ] || die "--no-nats and --managed-nats: give one"
    [ -z "$nats_conf_given" ] || die "--no-nats and --nats-conf: give one"
    [ -z "$nats_server" ] || die "--no-nats and --nats-server: give one"
    [ -n "$daemon$channel_creds$signer$keeper_creds$webhook$tunnel$host_tunnel$bridge_url$bridge_serve$server_service" ] ||
        die "--no-nats needs a service to install"
fi

if [ -n "$managed" ]; then
    [ -z "$nats_conf_given" ] || die "--managed-nats and --nats-conf: give one (the daemon runs the config of its [nats_server])"
    [ -z "$nats_server" ] || die "--managed-nats takes no --nats-server; set command in [nats_server] of the daemon config"
    [ -n "$daemon" ] || die "--managed-nats needs the daemon service; drop --no-daemon"
elif [ -z "$no_nats" ]; then
    [ -n "$nats_server" ] || nats_server=$(find_nats_server) ||
        die "nats-server not found beside ants, in ~/.ants/bin or on PATH (give --nats-server, or run ants setup)"
    nats_server=$(absolute "$nats_server")
    [ -x "$nats_server" ] || die "no nats-server binary at $nats_server"
    nats_conf=$(absolute "$nats_conf")
fi
if [ -n "$daemon" ]; then
    [ -n "$ants" ] || ants=$(command -v ants-node) || die "ants-node not found (give --ants PATH, or cargo install --path crates/ants-node)"
    ants=$(absolute "$ants")
    [ -x "$ants" ] || die "no ants-node binary at $ants"
fi
if [ -n "$channel_creds$signer$keeper_creds$webhook$bridge_url$bridge_serve$server_service" ]; then
    [ -n "$ants_server" ] || ants_server=$(command -v ants-server) || die "ants-server not found (give --ants-server PATH, or cargo install --path crates/ants-server)"
    ants_server=$(absolute "$ants_server")
    [ -x "$ants_server" ] || die "no ants-server binary at $ants_server"
fi
if [ -n "$daemon$channel_creds$signer$keeper_creds$webhook$bridge_url$bridge_serve$server_service" ]; then
    config=$(absolute "$config")
    webhook_config=$(absolute "$webhook_config")
fi
[ -z "$channel_creds" ] || channel_creds=$(absolute "$channel_creds")
[ -z "$keeper_creds" ] || keeper_creds=$(absolute "$keeper_creds")
if [ -n "$tunnel$host_tunnel" ]; then
    [ -n "$devtunnel" ] || devtunnel=$(command -v devtunnel) || die "devtunnel not found (give --devtunnel-bin)"
    devtunnel=$(absolute "$devtunnel")
    [ -x "$devtunnel" ] || die "no devtunnel binary at $devtunnel"
else
    [ -z "$devtunnel" ] || die "--devtunnel-bin needs --devtunnel TUNNEL or --devtunnel-host TUNNEL"
fi
if [ -n "$tunnel" ]; then
    [ -z "$token_file" ] || token_file=$(absolute "$token_file")
else
    [ -z "$token_file" ] || die "--devtunnel-token needs --devtunnel TUNNEL"
fi
[ -z "$tunnel" ] || [ -z "$bridge_url" ] || die "--devtunnel and --bridge both listen on 127.0.0.1:7422; give one"
if [ -n "$bridge_url$bridge_serve" ]; then
    [ -z "$bridge_token" ] || bridge_token=$(absolute "$bridge_token")
else
    [ -z "$bridge_token" ] || die "--bridge-token needs --bridge URL or --bridge-serve"
fi
if [ -n "$bridge_url" ]; then
    [ -z "$bridge_ca" ] || bridge_ca=$(absolute "$bridge_ca")
else
    [ -z "$bridge_proxy" ] || die "--bridge-proxy needs --bridge URL"
    [ -z "$bridge_ca" ] || die "--bridge-ca needs --bridge URL"
fi
if [ -z "$out" ]; then
    [ -n "$managed$no_nats" ] || [ -f "$nats_conf" ] ||
        die "no nats-server configuration at $nats_conf (write one with \`ants leaf config\`)"
    [ -z "$daemon" ] || [ -f "$config" ] || die "no daemon config file at $config (see docs/config.md)"
    [ -z "$managed" ] || grep -Eq '^[[:space:]]*\[nats_server\]' "$config" ||
        die "--managed-nats: no [nats_server] table in $config; add one naming the nats-server configuration (see docs/config.md)"
    [ -z "$signer" ] || [ -f "$config" ] || die "no config file at $config for the signer's templates"
    [ -z "$token_file" ] || [ -r "$token_file" ] || die "no devtunnel token file at $token_file"
    [ -z "$channel_creds" ] || [ -r "$channel_creds" ] || die "no channel manager credentials at $channel_creds"
    [ -z "$keeper_creds" ] || [ -r "$keeper_creds" ] || die "no keeper credentials at $keeper_creds (issue them with \`ants auth keeper\`)"
    [ -z "$webhook" ] || [ -f "$webhook_config" ] || die "no webhook config file at $webhook_config (see docs/webhooks.md)"
    [ -z "$bridge_token" ] || [ -r "$bridge_token" ] || die "no bridge token file at $bridge_token"
    [ -z "$bridge_ca" ] || [ -r "$bridge_ca" ] || die "no CA certificates at $bridge_ca"
fi
if [ -z "$managed$no_nats" ] && [ -z "$tunnel$bridge_url" ] && [ -f "$nats_conf" ] &&
    grep -Eq 'nats-leaf://(127\.0\.0\.1|localhost|\[::1\]):' "$nats_conf"; then
    printf 'install-units: the uplink in %s is on this machine; for one through a Dev Tunnel or the HTTPS bridge, add %s\n' \
        "$nats_conf" '--devtunnel TUNNEL or --bridge URL' >&2
fi

# The installed name of the unit file $1 of contrib/: the daemon's, the nats-server's, the signer's and the keeper's
# carry the colony's name where one is given, as ants-daemon@NAME.service and ants.daemon.NAME.plist.
installed_as() {
    if [ -n "$colony" ]; then
        case "$1" in
        ants.daemon.plist | ants.nats.plist | ants.signer.plist | ants.keeper.plist) printf '%s.%s.plist\n' "${1%.plist}" "$colony"; return ;;
        ants-daemon.service | ants-nats.service | ants-signer.service | ants-keeper.service)
            printf '%s@%s.service\n' "${1%.service}" "$colony"
            return
            ;;
        esac
    fi
    printf '%s\n' "$1"
}

with_nats=1
[ -z "$managed$no_nats" ] || with_nats=
case "$(uname -s)" in
Darwin)
    kind=launchd
    nats_unit=ants.nats.plist
    units="${tunnel:+ants.devtunnel.plist }${bridge_url:+ants.bridge.plist }${with_nats:+$nats_unit}${daemon:+ ants.daemon.plist}${channel_creds:+ ants.channels.plist}${signer:+ ants.signer.plist}${server_service:+ ants.server.plist}${keeper_creds:+ ants.keeper.plist}${webhook:+ ants.webhook.plist}${host_tunnel:+ ants.devtunnel-host.plist}${bridge_serve:+ ants.bridge-serve.plist} ants.logrotate.plist"
    dest=${out:-$HOME/Library/LaunchAgents}
    logs_root=$HOME/Library/Logs/ants
    logs=$logs_root${colony:+/$colony}
    ;;
Linux)
    kind=systemd
    nats_unit=ants-nats.service
    units="${tunnel:+ants-devtunnel.service }${bridge_url:+ants-bridge.service }${with_nats:+$nats_unit}${daemon:+ ants-daemon.service}${channel_creds:+ ants-channels.service}${signer:+ ants-signer.service}${server_service:+ ants-server.service}${keeper_creds:+ ants-keeper.service}${webhook:+ ants-webhook.service}${host_tunnel:+ ants-devtunnel-host.service}${bridge_serve:+ ants-bridge-serve.service}"
    dest=${out:-$HOME/.config/systemd/user}
    logs=
    logs_root=
    ;;
*) die "unsupported system: $(uname -s)" ;;
esac
nats_unit=$(installed_as "$nats_unit")
nats_dependencies=
[ -z "$no_nats" ] || nats_dependencies='/^Wants=ants-nats/d;/^After=ants-nats/d;'
if [ -n "$managed" ] && [ -z "$out" ] && [ -f "$dest/$nats_unit" ]; then
    if [ "$kind" = launchd ]; then
        remove="launchctl bootout gui/$(id -u)/${nats_unit%.plist} && rm $dest/$nats_unit"
    else
        remove="systemctl --user disable --now $nats_unit && rm $dest/$nats_unit"
    fi
    die "--managed-nats: the service $dest/$nats_unit runs nats-server already; remove it first ($remove), or drop --managed-nats"
fi

# Escapes $1 for a sed replacement, and for XML in plists or specifiers in systemd units.
escape() {
    v=$1
    if [ "$kind" = launchd ]; then
        v=$(printf '%s' "$v" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g')
    else
        v=$(printf '%s' "$v" | sed -e 's/%/%%/g')
    fi
    printf '%s' "$v" | sed -e 's/[\\|&]/\\&/g'
}

# Lines marked @IF_X@ stay only when X is given, those marked @IF_NO_X@ only when not; the marker goes. X: TOKEN (a
# devtunnel token file), BRIDGE_TOKEN, BRIDGE_PROXY, BRIDGE_CA, COLONY (`--colony`, the colony the signer acts in).
drop=
for flag in "TOKEN=$token_file" "BRIDGE_TOKEN=$bridge_token" "BRIDGE_PROXY=$bridge_proxy" "BRIDGE_CA=$bridge_ca" "COLONY=$colony"; do
    if [ -n "${flag#*=}" ]; then
        drop="$drop/@IF_NO_${flag%%=*}@/d;"
    else
        drop="$drop/@IF_${flag%%=*}@/d;"
    fi
done

# Names the colony in the units that carry it: the launchd labels, and the systemd units they wait for.
colony_names=
if [ -n "$colony" ]; then
    for name in daemon nats signer keeper; do
        if [ "$kind" = launchd ]; then
            colony_names="$colony_names/<string>ants\\.$name<\\/string>/s//<string>ants.$name.$colony<\\/string>/;"
        else
            colony_names="$colony_names/ants-$name\\.service/s//ants-$name@$colony.service/g;"
        fi
    done
fi

mkdir -p "$dest"
targets=
for unit in $units; do
    target=$(installed_as "$unit")
    targets="$targets $target"
    unit_logs=$logs
    [ "$unit" != ants.logrotate.plist ] || unit_logs=$logs_root
    case "$unit" in
    ants.server.*|ants-server.*|ants.channels.*|ants-channels.*|ants.signer.*|ants-signer.*|ants.keeper.*|ants-keeper.*|ants.webhook.*|ants-webhook.*|ants.bridge.*|ants-bridge.*|ants.bridge-serve.*|ants-bridge-serve.*)
        unit_ants=$ants_server
        ;;
    *) unit_ants=$ants ;;
    esac
    keeper_tasks=
    if [ -n "$no_tasks" ]; then
        if [ "$kind" = launchd ]; then
            keeper_tasks='<string>--no-tasks</string>'
        else
            keeper_tasks=' --no-tasks'
        fi
    fi
    sed -e "$drop" \
        -e "$nats_dependencies" \
        -e "$colony_names" \
        -e 's/[[:space:]]*<!-- @IF_[A-Z_]*@ -->//' \
        -e 's/^@IF_[A-Z_]*@//' \
        -e "s|@ANTS@|$(escape "$unit_ants")|g" \
        -e "s|@NATS_SERVER@|$(escape "$nats_server")|g" \
        -e "s|@NATS_CONF@|$(escape "$nats_conf")|g" \
        -e "s|@CONFIG@|$(escape "$config")|g" \
        -e "s|@KEEPER_CONFIG@|$(escape "$config")|g" \
        -e "s|@KEEPER_TASKS@|$keeper_tasks|g" \
        -e "s|@COLONY@|$(escape "$colony")|g" \
        -e "s|@WEBHOOK_CONFIG@|$(escape "$webhook_config")|g" \
        -e "s|@DEVTUNNEL@|$(escape "$devtunnel")|g" \
        -e "s|@TUNNEL@|$(escape "$tunnel")|g" \
        -e "s|@HOST_TUNNEL@|$(escape "$host_tunnel")|g" \
        -e "s|@TOKEN_FILE@|$(escape "$token_file")|g" \
        -e "s|@CHANNEL_CREDS@|$(escape "$channel_creds")|g" \
        -e "s|@CREDS@|$(escape "$keeper_creds")|g" \
        -e "s|@BRIDGE_URL@|$(escape "$bridge_url")|g" \
        -e "s|@BRIDGE_TOKEN@|$(escape "$bridge_token")|g" \
        -e "s|@BRIDGE_PROXY@|$(escape "$bridge_proxy")|g" \
        -e "s|@BRIDGE_CA@|$(escape "$bridge_ca")|g" \
        -e "s|@PATH@|$(escape "$PATH")|g" \
        -e "s|@LOGS@|$(escape "$unit_logs")|g" \
        "$root/contrib/$kind/$unit" >"$dest/$target"
    if [ "$kind" = launchd ] && command -v plutil >/dev/null 2>&1; then
        plutil -lint -s "$dest/$target" || die "$dest/$target is not a valid property list"
    fi
    printf '%s\n' "$dest/$target"
done
[ -z "$out" ] || exit 0

if [ "$kind" = launchd ]; then
    mkdir -p "$logs"
    domain=gui/$(id -u)
    for unit in $targets; do
        label=${unit%.plist}
        if launchctl bootout "$domain/$label" 2>/dev/null; then
            i=0
            while launchctl print "$domain/$label" >/dev/null 2>&1 && [ $i -lt 150 ]; do
                sleep 1
                i=$((i + 1))
            done
        fi
        launchctl bootstrap "$domain" "$dest/$unit"
    done
    printf 'started; logs in %s\n' "$logs"
else
    names=$(printf '%s\n' $targets | tr '\n' ' ')
    systemctl --user daemon-reload
    # shellcheck disable=SC2086
    systemctl --user enable $names
    # shellcheck disable=SC2086
    systemctl --user restart $names
    at=${colony:+@$colony}
    printf 'started; logs: journalctl --user%s%s%s%s%s%s%s%s%s%s%s\n' "${tunnel:+ -u ants-devtunnel}" \
        "${bridge_url:+ -u ants-bridge}" "${with_nats:+ -u ants-nats$at}" "${daemon:+ -u ants-daemon$at}" "${channel_creds:+ -u ants-channels}" \
        "${signer:+ -u ants-signer$at}" "${server_service:+ -u ants-server}" "${keeper_creds:+ -u ants-keeper$at}" \
        "${webhook:+ -u ants-webhook}" "${host_tunnel:+ -u ants-devtunnel-host}" "${bridge_serve:+ -u ants-bridge-serve}"
    if [ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null)" != yes ]; then
        printf 'to keep them running without a login session: loginctl enable-linger %s\n' "$(id -un)"
    fi
fi
