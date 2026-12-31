#!/usr/bin/env bash
# Measures produce, consume and streams rates on each backend against one Kafka broker, which it runs on this machine with the `java` of JAVA_HOME
# or the path. The broker is not in a container, as scripts/with-kafka.sh starts them: on macOS a container's ports are forwarded to it through
# the container runtime, which limits the rates measured and takes processor time from the clients.
#
#   scripts/benchmark.sh [jvm|js|native|all]
#
# XKAFKA_VERSION names the xkafka release measured (default 0.8.0); XKAFKA_BENCH_RECORDS, XKAFKA_BENCH_VALUE_BYTES, XKAFKA_BENCH_KEYS and
# XKAFKA_BENCH_PARTITIONS size the run.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
project_dir="$(cd "$script_dir/.." && pwd)"
benchmarks_dir="$project_dir/benchmarks"

commands=()
case "${1:-all}" in
  jvm)    commands=(benchJVM/run) ;;
  js)     commands=(benchJS/run) ;;
  native) commands=(benchNative/run) ;;
  all)    commands=(benchJVM/run benchJS/run benchNative/run) ;;
  *)      echo "usage: $0 [jvm|js|native|all]" >&2; exit 2 ;;
esac

# Scala Native, and the C program that measures librdkafka used directly for Scala.js and Scala Native, link the librdkafka archive the main build
# prepares, and the libraries it was built against.
librdkafka_baseline=false
if [[ " ${commands[*]} " == *" benchNative/run "* || " ${commands[*]} " == *" benchJS/run "* ]]; then
  librdkafka_baseline=true
  (cd "$project_dir" && sbt clientNative/prepareLibrdkafka)
  prepared="$(find "$project_dir/modules/client/native/target" -maxdepth 1 -type d -name 'librdkafka-*' | sort | while read -r candidate; do
    if [[ -f "$candidate/include/librdkafka/rdkafka.h" && -f "$candidate/lib/librdkafka.a" ]]; then echo "$candidate"; fi
  done | head -1)"
  : "${prepared:?could not locate the prepared librdkafka installation}"
  staged="$project_dir/target/benchmark-librdkafka-static"
  rm -rf "$staged" && mkdir -p "$staged/lib"
  ln -s "$prepared/include" "$staged/include"
  cp "$prepared/lib/librdkafka.a" "$staged/lib/librdkafka.a"
  export XKAFKA_LIBRDKAFKA_PREFIX="$staged"
  if [[ "$(uname -s)" == "Darwin" ]]; then
    search_paths=""
    include_paths=""
    for formula in openssl@3 zstd zlib; do
      prefix="$(brew --prefix "$formula" 2>/dev/null || true)"
      if [[ -n "$prefix" && -d "$prefix/lib" ]]; then
        search_paths="$search_paths -L$prefix/lib"
        include_paths="$include_paths -I$prefix/include"
      fi
    done
    export XKAFKA_LIBRDKAFKA_SEARCH_PATHS="${search_paths# }"
    export XKAFKA_INCLUDE_PATHS="${include_paths# }"
    openssl="$(brew --prefix openssl@3 2>/dev/null || true)"
    if [[ -n "$openssl" ]]; then export XKAFKA_OPENSSL_LIBRARIES="$openssl/lib/libssl.dylib $openssl/lib/libcrypto.dylib"; fi
  fi
fi

run="sbt ${commands[*]}"
if [[ "$librdkafka_baseline" == true ]]; then
  baseline="$project_dir/target/benchmark-librdkafka"
  libraries=(-lssl -lcrypto)
  if [[ -n "${XKAFKA_OPENSSL_LIBRARIES:-}" ]]; then read -r -a libraries <<<"$XKAFKA_OPENSSL_LIBRARIES"; fi
  read -r -a search <<<"${XKAFKA_LIBRDKAFKA_SEARCH_PATHS:-}"
  read -r -a includes <<<"${XKAFKA_INCLUDE_PATHS:-}"
  cc -O2 -o "$baseline" "$benchmarks_dir/librdkafka/bench.c" -I"$staged/include" ${includes[@]+"${includes[@]}"} -L"$staged/lib" ${search[@]+"${search[@]}"} \
    -lrdkafka ${libraries[@]+"${libraries[@]}"} -lz -lzstd -lpthread -lm
  run="$run && $baseline"
fi

# The Apache Kafka release the integration tests' broker image holds, downloaded once into target and checked against its published checksum.
kafka_version=4.3.1
kafka_sha512=c7d7b2318cb51aa0c61d3246a51c349210073c5c9b754947ef965a439f2f939e8600f204e134a75ac31faf3829c9370960ef7c6a9886c8a1dbf0339a21f4c54c
kafka_home="$project_dir/target/kafka_2.13-$kafka_version"
if [[ ! -x "$kafka_home/bin/kafka-server-start.sh" ]]; then
  archive="$project_dir/target/kafka_2.13-$kafka_version.tgz"
  mkdir -p "$project_dir/target"
  curl --fail --silent --show-error --location --retry 5 --output "$archive" \
    "https://archive.apache.org/dist/kafka/$kafka_version/kafka_2.13-$kafka_version.tgz"
  if [[ "$(shasum -a 512 "$archive" | cut -d ' ' -f 1)" != "$kafka_sha512" ]]; then
    rm -f "$archive"
    echo "the Kafka $kafka_version download does not match its checksum" >&2
    exit 1
  fi
  tar -xzf "$archive" -C "$project_dir/target"
  rm -f "$archive"
fi

# One broker that is also its own controller, set as the integration tests' main broker is, with fresh data each run, kept with its log when
# the run fails.
port=19092
if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
  echo "port $port is in use; stop what listens on it first" >&2
  exit 1
fi
broker_dir="$project_dir/target/benchmark-broker-$$"
mkdir -p "$broker_dir"
cat >"$broker_dir/server.properties" <<EOF
node.id=1
process.roles=broker,controller
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$((port + 10000))
advertised.listeners=PLAINTEXT://127.0.0.1:$port
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
controller.quorum.voters=1@127.0.0.1:$((port + 10000))
log.dirs=$broker_dir/data
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
group.streams.min.heartbeat.interval.ms=500
group.streams.heartbeat.interval.ms=500
group.streams.num.standby.replicas=1
transaction.state.log.min.isr=1
transaction.state.log.replication.factor=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
EOF
"$kafka_home/bin/kafka-storage.sh" format --cluster-id 4L6g3nShT-eMCtK--X86sw --config "$broker_dir/server.properties" >"$broker_dir/format.log" 2>&1 \
  || { cat "$broker_dir/format.log" >&2; exit 1; }
LOG_DIR="$broker_dir/logs" "$kafka_home/bin/kafka-server-start.sh" "$broker_dir/server.properties" >"$broker_dir/broker.log" 2>&1 &
broker=$!
cleanup() {
  status=$?
  set +e
  # Bash 3.2, as macOS ships it, reports 0 here when an unbound variable stopped the script, so only a finished run counts as success.
  [[ "$status" -ne 0 || "${finished:-}" == 1 ]] || status=1
  kill "$broker" 2>/dev/null
  wait "$broker" 2>/dev/null
  if [[ "$status" -eq 0 ]]; then
    rm -rf "$broker_dir"
  else
    tail -50 "$broker_dir/broker.log"
    echo "the broker's data and log are in $broker_dir" >&2
  fi
  exit "$status"
}
trap cleanup EXIT
for _ in $(seq 1 60); do
  if "$kafka_home/bin/kafka-broker-api-versions.sh" --bootstrap-server "127.0.0.1:$port" >/dev/null 2>&1; then break; fi
  kill -0 "$broker" 2>/dev/null || { echo "the broker stopped" >&2; exit 1; }
  sleep 1
done
"$kafka_home/bin/kafka-broker-api-versions.sh" --bootstrap-server "127.0.0.1:$port" >/dev/null

export XKAFKA_INTEGRATION_BOOTSTRAP_SERVERS="127.0.0.1:$port"
(cd "$benchmarks_dir" && bash -c "$run")
finished=1
