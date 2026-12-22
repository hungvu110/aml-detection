#!/bin/sh
# Writes the size of the Docker Desktop disk image for the textfile collector of node_exporter (run by aml-docker-raw-metrics.timer).
# allocated = what the file really takes on the laptop disk; apparent = the limit set in Docker Desktop. The file is sparse and never
# gives blocks back by itself: allocated minus what the VM uses inside is the slack that `virt-sparsify --in-place` can return (doc 12, R1).
# Usage: aml-docker-raw-metrics.sh <path of Docker.raw> <textfile directory>
set -eu
raw="$1"; dir="$2"; out="$dir/aml_docker_raw.prom"
if [ -f "$raw" ]; then
  allocated=$(( $(stat -c %b "$raw") * $(stat -c %B "$raw") )); apparent=$(stat -c %s "$raw"); present=1
else
  allocated=0; apparent=0; present=0
fi
tmp="$(mktemp "$dir/.aml_docker_raw.XXXXXX")"
cat > "$tmp" <<METRICS
# HELP aml_docker_raw_present 1 when the Docker Desktop disk image exists
# TYPE aml_docker_raw_present gauge
aml_docker_raw_present $present
# HELP aml_docker_raw_allocated_bytes Bytes the disk image takes on the laptop disk
# TYPE aml_docker_raw_allocated_bytes gauge
aml_docker_raw_allocated_bytes $allocated
# HELP aml_docker_raw_apparent_bytes Size of the disk image as set in Docker Desktop (the limit)
# TYPE aml_docker_raw_apparent_bytes gauge
aml_docker_raw_apparent_bytes $apparent
METRICS
chmod 644 "$tmp"
mv "$tmp" "$out"
