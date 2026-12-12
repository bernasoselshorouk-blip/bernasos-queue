#!/usr/bin/env bash
# تشغيل نظام حجز الدور على سيرفر VPS
# الاستخدام:  ./start.sh            (يشتغل على بورت 3000)
#             PORT=8080 ./start.sh  (بورت مختلف)
set -e
cd "$(dirname "$0")"
export PORT="${PORT:-3000}"
export NODE_ENV=production
echo "Queue system starting on port $PORT ..."
exec node server.js
