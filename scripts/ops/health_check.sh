#!/usr/bin/env bash
# Health check for all services

set -euo pipefail

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m' # No Color

# Configuration
API_URL="${API_URL:-http://localhost:17001}"

source "$(dirname "${BASH_SOURCE[0]}")/matrixone.sh"
load_matrixone_config

echo "🏥 Health Check"
echo "==============="
echo ""

# Check API Server
echo -n "API Server (${API_URL}): "
if curl -sf "${API_URL}/health" > /dev/null 2>&1; then
    echo -e "${GREEN}✅ Healthy${NC}"
    API_STATUS=0
else
    echo -e "${RED}❌ Unhealthy${NC}"
    API_STATUS=1
fi

# Check MatrixOne
echo -n "MatrixOne (${DB_HOST}:${DB_PORT}): "
if select_matrixone_client mysql && \
   MYSQL_PWD="${DB_PASSWORD}" "${DB_CLIENT[@]}" -e "SELECT 1" </dev/null >/dev/null 2>&1; then
    echo -e "${GREEN}✅ Connected${NC}"
    DB_STATUS=0
else
    echo -e "${RED}❌ Connection failed${NC}"
    DB_STATUS=1
fi

echo ""

# Overall status
TOTAL_STATUS=$((API_STATUS + DB_STATUS))

if [ $TOTAL_STATUS -eq 0 ]; then
    echo -e "${GREEN}✅ All services healthy${NC}"
    exit 0
else
    echo -e "${RED}❌ Some services are unhealthy${NC}"
    echo ""
    echo "Troubleshooting:"
    echo "  • Check logs: make dev-api-logs, make dev-deps-logs"
    echo "  • Check status: make dev-status"
    echo "  • Restart services: make dev-restart"
    exit 1
fi
