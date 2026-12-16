#!/usr/bin/env bash
# Backup of the platform to a folder outside the cluster (doc 08 section 9): every Postgres database and the MinIO buckets.
#
#   deploy/scripts/backup.sh [destination]          default: ~/aml-backup
#
# Needs kubectl (with access to the cluster) and mc on this machine. Nothing in the cluster is changed: the script only reads.
#
# What is in the backup:
#   <destination>/postgres/<time>/   globals.sql and one pg_dump (custom format) for each database; the last KEEP_DUMPS runs are kept
#   <destination>/minio/<bucket>/    a mirror of every bucket except SKIP_BUCKETS; files are added and never removed, so a deletion in the
#                                    cluster does not delete the copy
# Not copied: aml-landing (the replayer makes it again) and aml-sparklogs (expires after 14 days).
# The backup holds the labels (bronze) and the password hashes of Keycloak: it is readable only by its owner; keep it that way.
# A folder on the same disk protects against losing the cluster or a Docker volume, not against losing the disk.
set -euo pipefail

DEST="${1:-$HOME/aml-backup}"
KEEP_DUMPS="${KEEP_DUMPS:-7}"
SKIP_BUCKETS="aml-landing aml-sparklogs"
PORT="${BACKUP_MINIO_PORT:-19800}"
REPO="$(cd "$(dirname "$0")/../.." && pwd)"

umask 077
mkdir -p "$DEST"
DEST="$(cd "$DEST" && pwd)"
case "$DEST/" in "$REPO"/*) echo "the destination must be outside the repository (the repository is public)" >&2; exit 1 ;; esac

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }

# ---- Postgres ----------------------------------------------------------------------------------------------------------------------------
pg() { kubectl -n platform exec postgres-0 -- "$@"; }
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
PARTIAL="$DEST/postgres/.partial-$STAMP"
mkdir -p "$PARTIAL"
log "postgres: dumping"
pg pg_dumpall -U postgres --globals-only > "$PARTIAL/globals.sql"
for db in $(pg psql -U postgres -Atc "select datname from pg_database where not datistemplate and datallowconn order by 1"); do
  pg pg_dump -U postgres -Fc "$db" > "$PARTIAL/$db.dump"
  log "postgres: $db $(du -h "$PARTIAL/$db.dump" | cut -f1)"
done
mv "$PARTIAL" "$DEST/postgres/$STAMP"   # a half-written dump never looks like a finished one
ls -1d "$DEST"/postgres/2* | sort | head -n -"$KEEP_DUMPS" | xargs -r rm -rf --

# ---- MinIO -------------------------------------------------------------------------------------------------------------------------------
kubectl -n aml port-forward svc/minio "$PORT:9000" >/dev/null 2>&1 &
FORWARD=$!
trap 'kill $FORWARD 2>/dev/null || true' EXIT
secret() { kubectl -n aml get secret minio-root -o "jsonpath={.data.$1}" | base64 -d; }
# in the environment, not on a command line, so the password does not show in the process list
export MC_HOST_backup="http://$(secret rootUser):$(secret rootPassword)@127.0.0.1:$PORT"
for _ in $(seq 1 30); do mc ls backup >/dev/null 2>&1 && break; sleep 1; done
mc ls backup >/dev/null   # fail loudly if MinIO cannot be reached: an empty loop below would look like a successful backup

for bucket in $(mc ls backup | awk '{print $NF}' | tr -d /); do
  case " $SKIP_BUCKETS " in *" $bucket "*) continue ;; esac
  mkdir -p "$DEST/minio/$bucket"
  # The Delta logs first, then everything else: a commit is written after its data files, so every file that a copied log names exists
  # and is copied in the second pass, even while a job is writing.
  for dir in $(mc find "backup/$bucket" --path '*/_delta_log/*' | sed 's|/_delta_log/.*|/_delta_log|' | sort -u); do
    mc mirror --quiet --overwrite "$dir" "$DEST/minio/${dir#backup/}" >/dev/null
  done
  mc mirror --quiet --overwrite --exclude '*/_delta_log/*' "backup/$bucket" "$DEST/minio/$bucket" >/dev/null
  log "minio: $bucket $(du -sh "$DEST/minio/$bucket" | cut -f1)"
done
log "backup finished: $DEST"
