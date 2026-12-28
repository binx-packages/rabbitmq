#!/bin/sh
# Runs the package's tests against a real RabbitMQ in Docker, with
# coverage: ./test.sh [binx test arguments]
#
# RabbitMQ 4.4 by default; 4.3 with RABBITMQ_VERSION=4.3 ./test.sh, and
# both, one after the other, with ./test.sh --all.
#
# The server listens on 127.0.0.1:55672 (AMQP) and 127.0.0.1:55671 (TLS,
# tests/data's certificates), with the user binx (password binx-secret, or
# tests/data/client.pem for the EXTERNAL login), a user reader that can only
# read, and the virtual hosts / and shop (tests/data/rabbitmq.conf).
set -eu
cd "$(dirname "$0")"

if [ "${1:-}" = "--all" ]; then
  shift
  for v in 4.3 4.4; do
    echo "== rabbitmq $v"
    RABBITMQ_VERSION=$v ./test.sh "$@" || exit 1
  done
  exit 0
fi

case "${RABBITMQ_VERSION:-4.4}" in
  4.3) image=rabbitmq:4.3.9-alpine ;;
  4.4) image=rabbitmq:4.4.2-alpine ;;
  *) echo "test.sh: RabbitMQ 4.3 or 4.4" >&2; exit 2 ;;
esac

name=binx-rabbitmq-test
docker rm -fv "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" -p 127.0.0.1:55672:5672 -p 127.0.0.1:55671:5671 -p 127.0.0.1:55673:15672 \
  -v "$PWD/tests/data:/testdata:ro" \
  -v "$PWD/tests/data/rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro" \
  -v "$PWD/tests/data/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro" \
  -v "$PWD/tests/data/metrics.conf:/etc/rabbitmq/conf.d/90-binx-metrics.conf:ro" \
  "$image" >/dev/null

# KEEP=1 leaves the server running afterwards, to run single test files.
if [ -z "${KEEP:-}" ]; then
  trap 'docker rm -fv "$name" >/dev/null 2>&1' EXIT
fi

# Ready when it accepts AMQP connections.
tries=0
until docker exec -u rabbitmq "$name" rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1; do
  tries=$((tries + 1))
  if [ "$tries" -gt 90 ]; then
    echo "test.sh: RabbitMQ didn't start" >&2
    docker logs "$name" >&2
    exit 1
  fi
  sleep 1
done
docker exec -u rabbitmq "$name" rabbitmqctl -q add_vhost shop >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q set_permissions -p shop binx '.*' '.*' '.*' >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q add_user reader reader-secret >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q set_permissions -p / reader '^$' '^$' '.*' >/dev/null
# tests/recover_test.bx closes this user's connections through the management
# API (127.0.0.1:55673), to see them come back.
docker exec -u rabbitmq "$name" rabbitmqctl -q add_user recoverer recoverer-secret >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q set_permissions -p / recoverer '.*' '.*' '.*' >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q add_user quitter quitter-secret >/dev/null
docker exec -u rabbitmq "$name" rabbitmqctl -q set_permissions -p / quitter '.*' '.*' '.*' >/dev/null

binx test --coverage --min 100 "$@"

# The example runs too, against the same server.
if [ $# -eq 0 ]; then
  (cd examples && binx run orders.bx)
fi
