#!/usr/bin/env bash
# Backup MatrixOne database

set -euo pipefail
umask 077

# Configuration
BACKUP_DIR="${BACKUP_DIR:-./backups}"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

source "$(dirname "${BASH_SOURCE[0]}")/matrixone.sh"
load_matrixone_config
select_matrixone_client mysqldump

BACKUP_NAME="astra_backup_${TIMESTAMP}.sql"
BACKUP_FILE="${BACKUP_DIR}/${BACKUP_NAME}.gz"

echo "🔄 Starting database backup..."
echo "   Database: ${DB_NAME}"
echo "   Host: ${DB_HOST}:${DB_PORT}"
echo "   Backup file: ${BACKUP_FILE}"

# Create backup directory
mkdir -p "${BACKUP_DIR}"
# Reserve this timestamp before installing cleanup so a competing job cannot
# truncate or remove the active dump. Keep staging on the destination filesystem.
STAGING_DIR="${BACKUP_FILE}.tmp"
mkdir -m 700 "${STAGING_DIR}"
TEMP_BACKUP="${STAGING_DIR}/${BACKUP_NAME}"
trap 'rm -f "${TEMP_BACKUP}" "${TEMP_BACKUP}.gz"; rmdir "${STAGING_DIR}"' EXIT
if [[ -e "${BACKUP_FILE}" || -L "${BACKUP_FILE}" ]]; then
    echo "Error: backup already exists: ${BACKUP_FILE}" >&2
    exit 1
fi

MYSQL_PWD="${DB_PASSWORD}" "${DB_CLIENT[@]}" "${DB_NAME}" > "${TEMP_BACKUP}"

# Publish only the completed archive.
echo "🗜️  Compressing backup..."
gzip "${TEMP_BACKUP}"
mv -n "${TEMP_BACKUP}.gz" "${BACKUP_DIR}/"
# Some mv implementations return success when -n skipped the rename.
if [[ -e "${TEMP_BACKUP}.gz" ]]; then
    echo "Error: backup appeared during export: ${BACKUP_FILE}" >&2
    exit 1
fi

# Get file size
BACKUP_SIZE=$(du -h "${BACKUP_FILE}" | cut -f1)

echo "✅ Backup completed successfully!"
echo "   File: ${BACKUP_FILE}"
echo "   Size: ${BACKUP_SIZE}"

# Optional: Upload to S3 (uncomment if needed)
# if [ -n "${AWS_S3_BUCKET}" ]; then
#     echo "☁️  Uploading to S3..."
#     aws s3 cp "${BACKUP_FILE}" "s3://${AWS_S3_BUCKET}/backups/"
#     echo "✅ Uploaded to S3"
# fi

# Optional: Clean old backups (keep last 7 days)
if [ "${CLEANUP_OLD_BACKUPS:-false}" = "true" ]; then
    echo "🧹 Cleaning old backups (keeping last 7 days)..."
    find "${BACKUP_DIR}" -name "astra_backup_*.sql.gz" -mtime +7 -delete
    echo "✅ Cleanup completed"
fi

echo ""
echo "📋 To restore this backup, run:"
echo "   ./scripts/ops/restore.sh ${BACKUP_FILE}"
