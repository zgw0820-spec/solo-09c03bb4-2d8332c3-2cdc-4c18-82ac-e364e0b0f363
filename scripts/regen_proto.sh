#!/usr/bin/env bash
# 从官方 proto 重新生成 gNMI Python gRPC stub。
# 依赖：pip install grpcio-tools
# 用法：bash scripts/regen_proto.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROTO_DIR="$ROOT/app/proto"
OUT_DIR="$ROOT/app/gen"

mkdir -p "$PROTO_DIR/gnmi" "$PROTO_DIR/gnmi_ext" "$OUT_DIR"

if [ ! -f "$PROTO_DIR/gnmi/gnmi.proto" ]; then
  curl -sSL -o "$PROTO_DIR/gnmi/gnmi.proto" \
    https://raw.githubusercontent.com/openconfig/gnmi/master/proto/gnmi/gnmi.proto
fi
if [ ! -f "$PROTO_DIR/gnmi_ext/gnmi_ext.proto" ]; then
  curl -sSL -o "$PROTO_DIR/gnmi_ext/gnmi_ext.proto" \
    https://raw.githubusercontent.com/openconfig/gnmi/master/proto/gnmi_ext/gnmi_ext.proto
fi

# 官方 gnmi.proto 使用仓库全路径 import gnmi_ext，本地生成需要改为扁平路径
sed -i 's#import "github.com/openconfig/gnmi/proto/gnmi_ext/gnmi_ext.proto";#import "gnmi_ext/gnmi_ext.proto";#' \
  "$PROTO_DIR/gnmi/gnmi.proto"

python -m grpc_tools.protoc \
  -I"$PROTO_DIR" \
  --python_out="$OUT_DIR" \
  --grpc_python_out="$OUT_DIR" \
  gnmi/gnmi.proto gnmi_ext/gnmi_ext.proto

touch "$OUT_DIR/__init__.py"
echo "stub generated in $OUT_DIR"
