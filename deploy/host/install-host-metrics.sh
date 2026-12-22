#!/usr/bin/env bash
# Installs the metrics of the LAPTOP for the monitoring in the cluster (doc 12, phase 4). Run with sudo, once; running it again is harmless.
#   - prometheus-node-exporter (the Ubuntu package), listening on 127.0.0.1:9100 only, with just two collectors: filesystem and textfile.
#     Docker Desktop reaches the laptop's localhost as host.docker.internal (192.168.65.2), so nothing is opened to the network or the firewall.
#   - aml-docker-raw-metrics.timer: every minute, the size of Docker.raw (allocated on disk and the limit).
# Undo: sudo systemctl disable --now aml-docker-raw-metrics.timer prometheus-node-exporter
#       sudo rm /etc/systemd/system/aml-docker-raw-metrics.* /usr/local/bin/aml-docker-raw-metrics.sh
#       sudo mv /etc/default/prometheus-node-exporter.orig /etc/default/prometheus-node-exporter   # if it exists
#       sudo apt remove prometheus-node-exporter
set -euo pipefail
[ "$(id -u)" -eq 0 ] || { echo "run it with sudo" >&2; exit 1; }
owner="${SUDO_USER:?run it with sudo from your own login, not from a root shell}"
home="$(getent passwd "$owner" | cut -d: -f6)"
raw="$home/.docker/desktop/vms/0/data/Docker.raw"
here="$(cd "$(dirname "$0")" && pwd)"

apt-get install -y prometheus-node-exporter
[ -f /etc/default/prometheus-node-exporter.orig ] || cp -a /etc/default/prometheus-node-exporter /etc/default/prometheus-node-exporter.orig
cat > /etc/default/prometheus-node-exporter <<'DEFAULTS'
# written by deploy/host/install-host-metrics.sh
ARGS="--web.listen-address=127.0.0.1:9100 --collector.disable-defaults --collector.filesystem --collector.textfile --collector.textfile.directory=/var/lib/prometheus/node-exporter"
DEFAULTS
mkdir -p /var/lib/prometheus/node-exporter

install -m 0755 "$here/aml-docker-raw-metrics.sh" /usr/local/bin/aml-docker-raw-metrics.sh
sed "s|^Environment=DOCKER_RAW=.*|Environment=DOCKER_RAW=$raw|" "$here/aml-docker-raw-metrics.service" > /etc/systemd/system/aml-docker-raw-metrics.service
install -m 0644 "$here/aml-docker-raw-metrics.timer" /etc/systemd/system/aml-docker-raw-metrics.timer
systemctl daemon-reload
systemctl enable --now aml-docker-raw-metrics.timer
systemctl restart prometheus-node-exporter
systemctl enable prometheus-node-exporter >/dev/null
sleep 2
systemctl start aml-docker-raw-metrics.service
echo "check: curl -s 127.0.0.1:9100/metrics | grep -E 'aml_docker_raw|node_filesystem_avail_bytes.*mountpoint=\"/\"'"
