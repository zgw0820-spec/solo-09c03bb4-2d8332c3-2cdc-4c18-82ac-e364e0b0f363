#!/bin/sh
set -eu

ROLE="${ROLE:-nms}"

case "$ROLE" in
  switch)
    echo "Starting switch ${SWITCH_NAME} gNMI=${GNMI_PORT} control=${CONTROL_PORT}"
    exec python -m app.run_switch
    ;;
  nms)
    echo "Starting NMS web on :${WEB_PORT}"
    exec python -m app.run_nms
    ;;
  *)
    echo "Unknown ROLE=$ROLE (expected switch|nms)" >&2
    exit 1
    ;;
esac
