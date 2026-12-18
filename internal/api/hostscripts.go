// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package api

import (
	"net/http"
	"path/filepath"
	"strings"
	"text/template"

	"github.com/brokerium/brokerium/internal/agenthost"
)

// scriptLayout fills the install and uninstall scripts with the layout of agent hosts. The
// install script writes the sudo rule to SudoersTemp first; SudoersLeftovers are such files of
// an interrupted install.
type scriptLayout struct {
	StateDir, KafkaDir, DataDir, ArtifactsDir, EnvFile, Binary string
	// ManagedDir and LogDir are the names of these directories in StateDir.
	ManagedDir, LogDir                                 string
	SudoersDir, SudoersFile, SudoersTemp               string
	SudoersLeftovers                                   string
	AgentUnit, KafkaUnit, AgentUnitFile, KafkaUnitFile string
	ExitNodeDeleted                                    int
}

// layoutUnder is the layout of agent hosts below root, "/" on hosts.
func layoutUnder(root string) scriptLayout {
	sudoers := filepath.Join(root, agenthost.SudoersFile)
	// sudo skips files whose names contain a dot.
	sibling := filepath.Join(filepath.Dir(sudoers), "."+filepath.Base(sudoers))
	return scriptLayout{
		StateDir:         filepath.Join(root, agenthost.StateDir),
		KafkaDir:         filepath.Join(root, agenthost.KafkaDir),
		DataDir:          filepath.Join(root, agenthost.DataDir),
		ArtifactsDir:     filepath.Join(root, agenthost.ArtifactsDir),
		ManagedDir:       agenthost.ManagedDir,
		LogDir:           agenthost.LogDir,
		EnvFile:          filepath.Join(root, agenthost.EnvFile),
		Binary:           filepath.Join(root, agenthost.Binary),
		SudoersDir:       filepath.Dir(sudoers),
		SudoersFile:      sudoers,
		SudoersTemp:      sibling + ".XXXXXX",
		SudoersLeftovers: sibling + ".*",
		AgentUnit:        agenthost.AgentUnit,
		KafkaUnit:        agenthost.KafkaUnit,
		AgentUnitFile:    filepath.Join(root, agenthost.UnitDir, agenthost.AgentUnit),
		KafkaUnitFile:    filepath.Join(root, agenthost.UnitDir, agenthost.KafkaUnit),
		ExitNodeDeleted:  agenthost.ExitNodeDeleted,
	}
}

var (
	installScript   = hostScript(installTemplate, layoutUnder("/"))
	uninstallScript = hostScript(uninstallTemplate, layoutUnder("/"))
)

func hostScript(text string, layout scriptLayout) string {
	var b strings.Builder
	if err := template.Must(template.New("").Parse(text)).Execute(&b, layout); err != nil {
		panic(err)
	}
	return b.String()
}

// installTemplate installs brokerium-agent as a systemd service on a Linux host.
const installTemplate = `#!/bin/sh
# SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
# Installs brokerium-agent as a systemd service under its own account, brokerium-agent. Kafka runs
# as its own unit ({{.KafkaUnit}}) under the kafka account, so restarting the agent never
# stops Kafka. The agent reaches the Kafka directories through the kafka group, and a sudo rule
# lets it start, stop, restart, enable and disable that unit and nothing else. Running the script
# again updates the agent and the sudo rule and keeps the directories of the host unless they are
# given; on a host whose agent runs as root it moves the agent to its own account. A running
# Kafka keeps running.
#
#   BROKERIUM_AGENT_SERVER, BROKERIUM_AGENT_TOKEN  required (Nodes page of the dashboard); running
#                                                  again keeps the token of the earlier install
#   BROKERIUM_AGENT_VERSION                        release tag, default: latest
#   BROKERIUM_AGENT_URL                            download URL of the binary (air-gapped installs)
#   BROKERIUM_AGENT_SHA256                         expected SHA-256 of that binary
#   BROKERIUM_AGENT_KAFKA_DATA_DIRS                Kafka data directories (log.dirs), separated by
#                                                  commas, several for JBOD
#   BROKERIUM_AGENT_KAFKA_DATA_DIR                 one data directory, default {{.DataDir}}
#   BROKERIUM_AGENT_KAFKA_METADATA_DIR             Kafka metadata directory (metadata.log.dir),
#                                                  default: in the first data directory
#   BROKERIUM_AGENT_KAFKA_LOG_DIR                  Kafka log files (LOG_DIR), default
#                                                  {{.StateDir}}/{{.LogDir}}
#   BROKERIUM_AGENT_KAFKA_DIR                      Kafka releases, default {{.KafkaDir}}
#   BROKERIUM_AGENT_KAFKA_CONFIG                   adopt a running node: its server.properties
#   BROKERIUM_AGENT_PREINSTALLED                   and its Kafka installation directory
#   BROKERIUM_AGENT_TAKEOVER_UNIT                  the operator's systemd unit of an adopted node,
#                                                  which Brokerium stops and disables when it
#                                                  takes the node over, such as kafka.service
#   HTTPS_PROXY, NO_PROXY                          HTTP CONNECT proxy for the downloads and for the
#                                                  agent; pass them after sudo, which drops them
#   BROKERIUM_AGENT_TRANSPORT                      mtls (default) or insecure: signed messages for
#                                                  a server behind a TLS-terminating proxy
#   BROKERIUM_AGENT_TLS                            insecure transport: system (default), skip-verify
#                                                  or none (plaintext)
#   BROKERIUM_AGENT_CA_FILE                        PEM file of extra CAs to verify the proxy with
set -eu
: "${BROKERIUM_AGENT_SERVER:?set BROKERIUM_AGENT_SERVER}"
[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo)" >&2; exit 1; }
[ -z "${BROKERIUM_AGENT_CA_FILE:-}" ] || [ -r "$BROKERIUM_AGENT_CA_FILE" ] ||
  { echo "BROKERIUM_AGENT_CA_FILE $BROKERIUM_AGENT_CA_FILE is not readable" >&2; exit 1; }
SYSTEMCTL=$(command -v systemctl) || { echo "systemctl not found: the agent runs as a systemd service" >&2; exit 1; }
if ! command -v sudo >/dev/null || ! command -v visudo >/dev/null || [ ! -d {{.SudoersDir}} ]; then
  echo "sudo is not installed: install it (with /etc/sudoers.d) and run this again; the agent starts and stops Kafka through a sudo rule" >&2
  exit 1
fi
VERSION="${BROKERIUM_AGENT_VERSION:-latest}"
STATE={{.StateDir}}
ARTIFACTS_DIR={{.ArtifactsDir}}
MANAGED_DIR="$STATE/{{.ManagedDir}}"
ENV_FILE={{.EnvFile}}
# previous prints a setting of the environment file of an earlier install.
previous() {
  [ ! -f "$ENV_FILE" ] || sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1
}
# An enrolled agent keeps its identity, so changing the directories of a host needs no new token.
BROKERIUM_AGENT_TOKEN="${BROKERIUM_AGENT_TOKEN:-$(previous BROKERIUM_AGENT_TOKEN)}"
[ -n "$BROKERIUM_AGENT_TOKEN" ] || { echo "set BROKERIUM_AGENT_TOKEN" >&2; exit 1; }
# Directories keep the settings of an earlier install unless they are given; an empty
# BROKERIUM_AGENT_KAFKA_METADATA_DIR drops the metadata directory.
if [ -n "${BROKERIUM_AGENT_KAFKA_DATA_DIRS:-}" ] && [ -n "${BROKERIUM_AGENT_KAFKA_DATA_DIR:-}" ]; then
  echo "set BROKERIUM_AGENT_KAFKA_DATA_DIRS or BROKERIUM_AGENT_KAFKA_DATA_DIR, not both" >&2
  exit 1
fi
DATA_DIRS="${BROKERIUM_AGENT_KAFKA_DATA_DIRS:-${BROKERIUM_AGENT_KAFKA_DATA_DIR:-}}"
[ -n "$DATA_DIRS" ] || DATA_DIRS=$(previous BROKERIUM_AGENT_KAFKA_DATA_DIRS)
[ -n "$DATA_DIRS" ] || DATA_DIRS=$(previous BROKERIUM_AGENT_KAFKA_DATA_DIR)
DATA_DIRS="${DATA_DIRS:-{{.DataDir}}}"
METADATA_DIR="${BROKERIUM_AGENT_KAFKA_METADATA_DIR-$(previous BROKERIUM_AGENT_KAFKA_METADATA_DIR)}"
LOG_DIR="${BROKERIUM_AGENT_KAFKA_LOG_DIR:-$(previous BROKERIUM_AGENT_KAFKA_LOG_DIR)}"
LOG_DIR="${LOG_DIR:-$STATE/{{.LogDir}}}"
KAFKA_DIR="${BROKERIUM_AGENT_KAFKA_DIR:-$(previous BROKERIUM_AGENT_KAFKA_DIR)}"
KAFKA_DIR="${KAFKA_DIR:-{{.KafkaDir}}}"
ADOPT_CONFIG="${BROKERIUM_AGENT_KAFKA_CONFIG:-$(previous BROKERIUM_AGENT_KAFKA_CONFIG)}"
PREINSTALLED="${BROKERIUM_AGENT_PREINSTALLED:-$(previous BROKERIUM_AGENT_PREINSTALLED)}"
KAFKA_CONFIG="${ADOPT_CONFIG:-$STATE/server.properties}"
# Directories go into unit files and sudo-free agent commands: absolute paths of letters, digits
# and ._/@:+- without . or .. parts. Trailing slashes, which earlier versions accepted, are dropped.
dir() {
  d=$2
  while [ "$d" != "${d%/}" ] && [ "${d%/}" != "" ]; do d=${d%/}; done
  case "$d" in
    / | [!/]* | *[!A-Za-z0-9._/@:+-]* | *//* | */./* | */. | */../* | */..)
      echo "unsupported $1 $2: use an absolute path of letters, digits and ._/@:+- without . or .. parts" >&2; exit 1 ;;
  esac
  printf '%s\n' "$d"
}
# inside A B: A is B or lies below it.
inside() {
  case "$1/" in "$2"/*) return 0 ;; esac
  return 1
}
apart() {
  if inside "$2" "$4" || inside "$4" "$2"; then
    echo "the $1 $2 and the $3 $4 overlap" >&2
    exit 1
  fi
}
set -f
DIRS= DIRS_CSV= DIR_COUNT=0
for d in $(printf '%s\n' "$DATA_DIRS" | tr ',' ' '); do
  d=$(dir "data directory" "$d")
  for o in $DIRS; do apart "data directory" "$o" "data directory" "$d"; done
  DIRS="$DIRS $d" DIRS_CSV="${DIRS_CSV:+$DIRS_CSV,}$d" DIR_COUNT=$((DIR_COUNT + 1))
done
set +f
[ "$DIR_COUNT" -gt 0 ] || { echo "no Kafka data directory in BROKERIUM_AGENT_KAFKA_DATA_DIRS" >&2; exit 1; }
STORAGE=$DIRS
if [ -n "$METADATA_DIR" ]; then
  METADATA_DIR=$(dir "metadata directory" "$METADATA_DIR")
  case " $DIRS " in
    *" $METADATA_DIR "*) ;;
    *) for o in $DIRS; do apart "data directory" "$o" "metadata directory" "$METADATA_DIR"; done
      STORAGE="$STORAGE $METADATA_DIR" ;;
  esac
fi
LOG_DIR=$(dir "log directory" "$LOG_DIR")
KAFKA_DIR=$(dir "Kafka directory" "$KAFKA_DIR")
for o in $STORAGE; do
  apart "Kafka data in" "$o" "log directory" "$LOG_DIR"
  apart "Kafka data in" "$o" "Kafka directory" "$KAFKA_DIR"
  # The uninstall script removes the agent state with everything in it.
  ! inside "$o" "$STATE" || { echo "the Kafka data in $o must be outside $STATE" >&2; exit 1; }
done
apart "log directory" "$LOG_DIR" "Kafka directory" "$KAFKA_DIR"
! inside "$KAFKA_DIR" "$STATE" || { echo "the Kafka directory $KAFKA_DIR must be outside $STATE" >&2; exit 1; }
if inside "$LOG_DIR" "$STATE"; then
  case "${LOG_DIR#"$STATE"/}" in
    "$LOG_DIR" | */*) echo "a log directory in $STATE must be one of its entries, such as $STATE/{{.LogDir}}" >&2; exit 1 ;;
  esac
fi
case "$KAFKA_CONFIG" in
  [!/]*|*[!A-Za-z0-9._/@:+-]*) echo "unsupported path $KAFKA_CONFIG: use an absolute path of letters, digits and ._/@:+-" >&2; exit 1 ;;
esac
# The operator's unit of an adopted node, which the agent may stop, start, disable and enable to
# take the node over (ADR 0028); an empty BROKERIUM_AGENT_TAKEOVER_UNIT drops it.
TAKEOVER_UNIT="${BROKERIUM_AGENT_TAKEOVER_UNIT-$(previous BROKERIUM_AGENT_TAKEOVER_UNIT)}"
TAKEOVER_RULE=
if [ -n "$TAKEOVER_UNIT" ]; then
  case "$TAKEOVER_UNIT" in
    brokerium-*) echo "BROKERIUM_AGENT_TAKEOVER_UNIT $TAKEOVER_UNIT is a unit of Brokerium, not the operator's unit that runs Kafka" >&2; exit 1 ;;
    *[!A-Za-z0-9_.@-]* | [!A-Za-z0-9]*) TAKEOVER_UNIT=invalid/ ;;
    *.service) ;;
    *) TAKEOVER_UNIT=invalid/ ;;
  esac
  if [ "$TAKEOVER_UNIT" = invalid/ ] || [ ${#TAKEOVER_UNIT} -gt 208 ]; then
    echo "unsupported BROKERIUM_AGENT_TAKEOVER_UNIT: use the name of a systemd service of letters, digits and _.@-, such as kafka.service" >&2
    exit 1
  fi
  TAKEOVER_RULE=", $SYSTEMCTL stop $TAKEOVER_UNIT, $SYSTEMCTL start $TAKEOVER_UNIT, $SYSTEMCTL disable $TAKEOVER_UNIT, $SYSTEMCTL enable $TAKEOVER_UNIT"
fi
PROXY="${HTTPS_PROXY:-${https_proxy:-}}"
NOPROXY="${NO_PROXY:-${no_proxy:-}}"
if [ -n "$PROXY" ]; then
  export HTTPS_PROXY="$PROXY" https_proxy="$PROXY"
  [ -z "$NOPROXY" ] || export NO_PROXY="$NOPROXY" no_proxy="$NOPROXY"
fi
case "$(uname -m)" in
  x86_64|amd64) ARCH=amd64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
if [ -n "${BROKERIUM_AGENT_URL:-}" ]; then
  URL="$BROKERIUM_AGENT_URL"
elif [ "$VERSION" = latest ]; then
  URL="https://github.com/brokerium/brokerium/releases/latest/download/brokerium-agent-linux-${ARCH}"
else
  URL="https://github.com/brokerium/brokerium/releases/download/${VERSION}/brokerium-agent-linux-${ARCH}"
fi
AGENT_UNIT={{.AgentUnitFile}}
KAFKA_UNIT={{.KafkaUnitFile}}
# On a host whose agent ran as root, the files of the agent move to its account below.
CONVERT=1
if grep -qx 'User=brokerium-agent' "$AGENT_UNIT" 2>/dev/null; then CONVERT=0; fi
getent group kafka >/dev/null || groupadd --system kafka
id kafka >/dev/null 2>&1 || useradd --system --gid kafka --home-dir /var/lib/kafka --shell /usr/sbin/nologin kafka
getent group brokerium-agent >/dev/null || groupadd --system brokerium-agent
id brokerium-agent >/dev/null 2>&1 ||
  useradd --system --gid brokerium-agent --home-dir "$STATE" --shell /usr/sbin/nologin brokerium-agent
usermod -a -G kafka brokerium-agent
# The agent unit sets ProtectHome, so the file must also live outside /home, /root and /run/user.
case "${BROKERIUM_AGENT_CA_FILE:-}" in
  /home/* | /root/* | /run/user/*)
    echo "BROKERIUM_AGENT_CA_FILE must be outside /home, /root and /run/user, for example in /etc" >&2; exit 1 ;;
esac
[ -z "${BROKERIUM_AGENT_CA_FILE:-}" ] || runuser -u brokerium-agent -- test -r "$BROKERIUM_AGENT_CA_FILE" ||
  { echo "BROKERIUM_AGENT_CA_FILE $BROKERIUM_AGENT_CA_FILE is not readable by the brokerium-agent account" >&2; exit 1; }
# sudo skips files whose names contain a dot, so the rule takes effect only once visudo accepted it.
RULE=$(mktemp {{.SudoersTemp}})
cat > "$RULE" <<EOF
Defaults:brokerium-agent !requiretty
brokerium-agent ALL=(root) NOPASSWD: $SYSTEMCTL start {{.KafkaUnit}}, $SYSTEMCTL stop {{.KafkaUnit}}, $SYSTEMCTL restart {{.KafkaUnit}}, $SYSTEMCTL enable {{.KafkaUnit}}, $SYSTEMCTL disable {{.KafkaUnit}}$TAKEOVER_RULE
EOF
chmod 0440 "$RULE"
if ! visudo -cf "$RULE" >/dev/null; then
  rm -f "$RULE"
  echo "visudo rejected the sudo rule for brokerium-agent; the agent was not installed or changed" >&2
  exit 1
fi
mv -f "$RULE" {{.SudoersFile}}
if ! sudo -n -l -U brokerium-agent "$SYSTEMCTL" restart {{.KafkaUnit}} >/dev/null 2>&1; then
  echo "sudo ignores {{.SudoersFile}} (does /etc/sudoers include /etc/sudoers.d?); the agent was not installed or changed" >&2
  exit 1
fi
curl -fsSL "$URL" -o {{.Binary}}.new
if [ -n "${BROKERIUM_AGENT_URL:-}" ]; then
  WANT="${BROKERIUM_AGENT_SHA256:-}"
else
  # Release binaries are checked against the SHA256SUMS of the same release.
  WANT=$(curl -fsSL "${URL%/*}/SHA256SUMS" | awk -v f="brokerium-agent-linux-${ARCH}" '$2 == f {print $1}')
  [ -n "$WANT" ] || { echo "no checksum for brokerium-agent-linux-${ARCH} in the release" >&2; exit 1; }
fi
if [ -n "$WANT" ] && [ "$(sha256sum {{.Binary}}.new | cut -d' ' -f1)" != "$WANT" ]; then
  rm -f {{.Binary}}.new
  echo "checksum mismatch for $URL" >&2
  exit 1
fi
chmod 0755 {{.Binary}}.new
# Only the agent restarts. If a later step fails, it starts again with the unit systemd has loaded.
if [ -f "$AGENT_UNIT" ]; then
  systemctl stop {{.AgentUnit}}
  trap 'systemctl start {{.AgentUnit}}' EXIT
fi
mv {{.Binary}}.new {{.Binary}}
# The agent state holds its private keys (mode 0600); kafka only traverses it to read
# server.properties and the files of the agent for Kafka.
install -d -m 0711 -o brokerium-agent -g brokerium-agent "$STATE"
install -d -m 0755 -o brokerium-agent -g kafka "$KAFKA_DIR"
install -d -m 0755 -o brokerium-agent -g kafka "$ARTIFACTS_DIR"
# Files created in the data directories belong to the kafka group, through which the agent formats
# and wipes them.
for d in $STORAGE; do
  install -d -m 2770 -o kafka -g kafka "$d"
done
# The agent owns its state, so the directories in it are created only when they do not exist:
# links it may have placed there must not make root change other files.
if inside "$LOG_DIR" "$STATE"; then
  if [ ! -e "$LOG_DIR" ] && [ ! -h "$LOG_DIR" ]; then
    (umask 0007 && mkdir "$LOG_DIR")
    chown -h kafka:kafka "$LOG_DIR"
  fi
else
  install -d -m 2770 -o kafka -g kafka "$LOG_DIR"
fi
if [ ! -e "$MANAGED_DIR" ] && [ ! -h "$MANAGED_DIR" ]; then
  (umask 0027 && mkdir -m 2750 "$MANAGED_DIR")
  chown -h brokerium-agent:kafka "$MANAGED_DIR"
fi
if [ "$CONVERT" = 1 ]; then
  for f in node.json node.secret seal.key agent.pem agent.crt agent.key ca.crt state.json server.properties; do
    [ ! -e "$STATE/$f" ] || chown -h brokerium-agent:brokerium-agent "$STATE/$f"
  done
  [ -h "$MANAGED_DIR" ] || [ ! -d "$MANAGED_DIR" ] || chown -hR brokerium-agent:kafka "$MANAGED_DIR"
  # Should systemd restart Kafka before the agent takes over, it has to find the running release.
  RUNNING=
  [ ! -f "$KAFKA_UNIT" ] || RUNNING=$(sed -n 's|^ExecStart=\(/[^ ]*\)/bin/kafka-server-start\.sh .*|\1|p' "$KAFKA_UNIT")
  if [ -n "$RUNNING" ] && [ "$RUNNING" != "$KAFKA_DIR/current" ] && [ ! -e "$KAFKA_DIR/current" ] && [ ! -h "$KAFKA_DIR/current" ]; then
    ln -s "$RUNNING" "$KAFKA_DIR/current"
  fi
  chown -R brokerium-agent:kafka "$KAFKA_DIR"
fi
# Kafka created its files with umask 0022. The kafka account opens them to its group itself, so
# links placed in these directories cannot make root change other files.
# shellcheck disable=SC2086 # the directories contain no spaces
runuser -u kafka -g kafka -- find $STORAGE "$LOG_DIR" -user kafka ! -type l \
  \( ! -group kafka -o ! -perm -g=rw \) -exec chgrp kafka {} + -exec chmod g+rwX {} + ||
  echo "some files in $STORAGE $LOG_DIR stay closed to the kafka group; the agent may fail to wipe them" >&2
# The agent unit may write the Kafka directories; a missing data directory, such as an unmounted
# disk, does not keep the agent from starting.
RW_DIRS=
for d in $STORAGE; do RW_DIRS="$RW_DIRS -$d"; done
inside "$LOG_DIR" "$STATE" || RW_DIRS="$RW_DIRS -$LOG_DIR"
umask 077
{
  echo "BROKERIUM_AGENT_SERVER=${BROKERIUM_AGENT_SERVER}"
  echo "BROKERIUM_AGENT_TOKEN=${BROKERIUM_AGENT_TOKEN}"
  echo "BROKERIUM_AGENT_PROCESS=systemd"
  if [ "$DIR_COUNT" -gt 1 ]; then
    echo "BROKERIUM_AGENT_KAFKA_DATA_DIRS=${DIRS_CSV}"
  else
    echo "BROKERIUM_AGENT_KAFKA_DATA_DIR=${DIRS_CSV}"
  fi
  [ -z "$METADATA_DIR" ] || echo "BROKERIUM_AGENT_KAFKA_METADATA_DIR=${METADATA_DIR}"
  echo "BROKERIUM_AGENT_KAFKA_LOG_DIR=${LOG_DIR}"
  echo "BROKERIUM_AGENT_KAFKA_DIR=${KAFKA_DIR}"
  [ -z "$ADOPT_CONFIG" ] || echo "BROKERIUM_AGENT_KAFKA_CONFIG=${ADOPT_CONFIG}"
  [ -z "$PREINSTALLED" ] || echo "BROKERIUM_AGENT_PREINSTALLED=${PREINSTALLED}"
  [ -z "$TAKEOVER_UNIT" ] || echo "BROKERIUM_AGENT_TAKEOVER_UNIT=${TAKEOVER_UNIT}"
  [ -z "${BROKERIUM_AGENT_TRANSPORT:-}" ] || echo "BROKERIUM_AGENT_TRANSPORT=${BROKERIUM_AGENT_TRANSPORT}"
  [ -z "${BROKERIUM_AGENT_TLS:-}" ] || echo "BROKERIUM_AGENT_TLS=${BROKERIUM_AGENT_TLS}"
  [ -z "${BROKERIUM_AGENT_CA_FILE:-}" ] || echo "BROKERIUM_AGENT_CA_FILE=${BROKERIUM_AGENT_CA_FILE}"
  [ -z "$PROXY" ] || echo "HTTPS_PROXY=${PROXY}"
  [ -z "$PROXY" ] || [ -z "$NOPROXY" ] || echo "NO_PROXY=${NOPROXY}"
} > "$ENV_FILE"
umask 022
cat > "$KAFKA_UNIT" <<EOF
[Unit]
Description=Apache Kafka managed by brokerium-agent
After=network-online.target

[Service]
User=kafka
Group=kafka
UMask=0007
EnvironmentFile=-$STATE/kafka.env
Environment=LOG_DIR=$LOG_DIR
# kafka.env of the agent overrides it once the node is taken over.
Environment=BROKERIUM_KAFKA_CONFIG=$KAFKA_CONFIG
ExecStart=$KAFKA_DIR/current/bin/kafka-server-start.sh \${BROKERIUM_KAFKA_CONFIG}
KillSignal=SIGTERM
SuccessExitStatus=143
TimeoutStopSec=120
Restart=on-failure
LimitNOFILE=1000000

[Install]
WantedBy=multi-user.target
EOF
cat > "$AGENT_UNIT" <<EOF
[Unit]
Description=Brokerium agent for Apache Kafka
After=network-online.target
Wants=network-online.target

[Service]
User=brokerium-agent
Group=brokerium-agent
SupplementaryGroups=kafka
EnvironmentFile=$ENV_FILE
ExecStart={{.Binary}} run
Restart=always
RestartSec=5
# The agent exits with {{.ExitNodeDeleted}} once its node was deleted in Brokerium.
RestartPreventExitStatus={{.ExitNodeDeleted}}
# sudo has to gain root for the Kafka unit: keep NoNewPrivileges off and add no option implying it.
NoNewPrivileges=no
ProtectSystem=full
ProtectHome=yes
PrivateTmp=yes
ReadWritePaths=$STATE $KAFKA_DIR $ARTIFACTS_DIR$RW_DIRS

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now {{.AgentUnit}}
trap - EXIT
echo "brokerium-agent installed; it runs as brokerium-agent and enrolls with the server on first start."
`

func (a *NodesAPI) handleUninstallScript(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/x-shellscript")
	_, _ = w.Write([]byte(uninstallScript))
}

// uninstallTemplate removes brokerium-agent from a host that the install script set up.
const uninstallTemplate = `#!/bin/sh
# SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
# Removes brokerium-agent from a host that the install script set up: {{.AgentUnit}},
# the agent binary, the sudo rule, {{.EnvFile}}, the agent state in
# {{.StateDir}} and the brokerium-agent account. Kafka runs from the configuration and
# logs in that state, so nothing changes while {{.KafkaUnit}} is active unless the script
# may stop Kafka; the unit of Kafka goes with the agent. Kafka releases and data stay unless
# requested:
#
#   --stop-kafka    stop Kafka when it runs
#   --remove-kafka  remove the Kafka releases, BROKERIUM_AGENT_KAFKA_DIR of {{.EnvFile}}
#                   (default {{.KafkaDir}}), and the artifacts in {{.ArtifactsDir}}
#   --delete-data   delete the Kafka data directories and the metadata directory:
#                   BROKERIUM_AGENT_KAFKA_DATA_DIRS or BROKERIUM_AGENT_KAFKA_DATA_DIR and
#                   BROKERIUM_AGENT_KAFKA_METADATA_DIR of {{.EnvFile}}, default {{.DataDir}};
#                   once that file is gone, pass them after sudo
#
#   curl -fsSL <Brokerium URL>/api/v1/agent/uninstall.sh | sudo sh -s -- --stop-kafka
#
# Running it again removes what is left. The kafka account stays.
set -eu
usage() {
  echo "usage: uninstall.sh [--stop-kafka] [--remove-kafka] [--delete-data]"
}
STOP_KAFKA=0
REMOVE_KAFKA=0
DELETE_DATA=0
for arg in "$@"; do
  case "$arg" in
    --stop-kafka) STOP_KAFKA=1 ;;
    --remove-kafka) REMOVE_KAFKA=1 ;;
    --delete-data) DELETE_DATA=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option $arg" >&2; usage >&2; exit 2 ;;
  esac
done
[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo)" >&2; exit 1; }
command -v systemctl >/dev/null || { echo "systemctl not found: the agent runs as a systemd service" >&2; exit 1; }
STATE={{.StateDir}}
ARTIFACTS_DIR={{.ArtifactsDir}}
ENV_FILE={{.EnvFile}}
AGENT_UNIT={{.AgentUnitFile}}
KAFKA_UNIT={{.KafkaUnitFile}}
setting() {
  sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1
}
if [ -f "$ENV_FILE" ]; then
  DATA_DIRS=$(setting BROKERIUM_AGENT_KAFKA_DATA_DIRS)
  [ -n "$DATA_DIRS" ] || DATA_DIRS=$(setting BROKERIUM_AGENT_KAFKA_DATA_DIR)
  DATA_DIRS="${DATA_DIRS:-{{.DataDir}}}"
  METADATA_DIR=$(setting BROKERIUM_AGENT_KAFKA_METADATA_DIR)
  LOG_DIR=$(setting BROKERIUM_AGENT_KAFKA_LOG_DIR)
  KAFKA_DIR=$(setting BROKERIUM_AGENT_KAFKA_DIR)
else
  DATA_DIRS="${BROKERIUM_AGENT_KAFKA_DATA_DIRS:-${BROKERIUM_AGENT_KAFKA_DATA_DIR:-}}"
  METADATA_DIR="${BROKERIUM_AGENT_KAFKA_METADATA_DIR:-}"
  LOG_DIR=
  KAFKA_DIR="${BROKERIUM_AGENT_KAFKA_DIR:-}"
fi
KAFKA_DIR="${KAFKA_DIR:-{{.KafkaDir}}}"
set -f
DATA=
for d in $(printf '%s\n' "$DATA_DIRS" | tr ',' ' ') $METADATA_DIR; do
  case " $DATA " in *" $d "*) ;; *) DATA="$DATA $d" ;; esac
done
set +f
# deletable refuses to delete a path that is not the absolute path of a directory below /.
deletable() {
  case "$1" in
    /*[!/]*) ;;
    *) echo "refusing to delete $1: not the absolute path of a directory" >&2; exit 1 ;;
  esac
  case "$1" in
    *[!A-Za-z0-9._/@:+-]* | */. | */./* | */.. | */../*)
      echo "refusing to delete $1: use a path of letters, digits and ._/@:+- without . or .. parts" >&2; exit 1 ;;
  esac
}
if [ "$DELETE_DATA" = 1 ]; then
  [ -n "$DATA" ] || {
    echo "the Kafka data directories are unknown because $ENV_FILE is gone: pass BROKERIUM_AGENT_KAFKA_DATA_DIR=<directory> or BROKERIUM_AGENT_KAFKA_DATA_DIRS=<directories> after sudo" >&2
    exit 1
  }
  for d in $DATA; do deletable "$d"; done
fi
[ "$REMOVE_KAFKA" = 0 ] || deletable "$KAFKA_DIR"
KAFKA_ACTIVE=0
if systemctl is-active --quiet {{.KafkaUnit}}; then KAFKA_ACTIVE=1; fi
if [ "$KAFKA_ACTIVE" = 1 ] && [ "$STOP_KAFKA" = 0 ]; then
  echo "Kafka runs on this host as {{.KafkaUnit}}, from the configuration of the agent; nothing was changed." >&2
  echo "If its node still belongs to a cluster, decommission it in Brokerium first. Then run this again with --stop-kafka." >&2
  exit 1
fi

# The agent goes first, so that it does not start Kafka again.
if [ -f "$AGENT_UNIT" ] || systemctl is-active --quiet {{.AgentUnit}}; then
  systemctl disable --now {{.AgentUnit}} >/dev/null 2>&1 || systemctl stop {{.AgentUnit}}
  rm -f "$AGENT_UNIT"
  echo "stopped {{.AgentUnit}} and removed $AGENT_UNIT"
fi
if [ -f "$KAFKA_UNIT" ] || [ "$KAFKA_ACTIVE" = 1 ]; then
  [ "$KAFKA_ACTIVE" = 0 ] || echo "stopping Kafka; a controlled shutdown takes up to two minutes"
  systemctl disable --now {{.KafkaUnit}} >/dev/null 2>&1 || systemctl stop {{.KafkaUnit}}
  rm -f "$KAFKA_UNIT"
  echo "stopped {{.KafkaUnit}} and removed $KAFKA_UNIT"
fi
systemctl daemon-reload
systemctl reset-failed {{.AgentUnit}} {{.KafkaUnit}} >/dev/null 2>&1 || true
rm -f {{.SudoersLeftovers}} {{.Binary}}.new
for f in {{.SudoersFile}} "$ENV_FILE" {{.Binary}}; do
  if [ -e "$f" ]; then
    rm -f "$f"
    echo "removed $f"
  fi
done
if [ -e "$STATE" ]; then
  rm -rf "$STATE"
  echo "removed $STATE: the identity of the agent, the configuration and logs of Kafka"
fi
if id brokerium-agent >/dev/null 2>&1; then
  userdel brokerium-agent
  echo "removed the account brokerium-agent"
fi
if getent group brokerium-agent >/dev/null; then groupdel brokerium-agent; fi
for d in "$KAFKA_DIR" "$ARTIFACTS_DIR"; do
  [ -e "$d" ] || continue
  if [ "$REMOVE_KAFKA" = 1 ]; then
    rm -rf "$d"
    rmdir "$(dirname "$d")" 2>/dev/null || true
    echo "removed the Kafka releases and artifacts in $d"
  else
    echo "kept the Kafka releases and artifacts in $d; --remove-kafka removes them"
  fi
done
for d in $DATA; do
  [ -e "$d" ] || continue
  if [ "$DELETE_DATA" = 1 ]; then
    rm -rf "$d"
    echo "deleted the Kafka data in $d"
  else
    echo "kept the Kafka data in $d; --delete-data deletes it"
  fi
done
case "$LOG_DIR" in
  "" | "$STATE"/*) ;;
  *) [ ! -e "$LOG_DIR" ] || echo "kept the Kafka logs in $LOG_DIR" ;;
esac
echo "brokerium-agent is removed from this host."
`
