#!/bin/sh
# Start, stop or check Flyover, on Linux, macOS and Windows (in WSL2 or Git
# Bash, where Docker Desktop's `docker` is at hand).
#
#   ./flyover.sh                 start Flyover (the same as `start`)
#   ./flyover.sh start           start Flyover and its RDF store;
#       --store NAME             the RDF store to run beside Flyover: graphdb,
#                                qlever or rdf4j; or none, for Flyover alone
#       --build                  rebuild the images built here first
#       --pull always            fetch the newest published images first
#   ./flyover.sh stop            stop Flyover; the RDF store keeps running
#       --store                  stop the RDF store instead; Flyover keeps running
#       --all                    stop both
#   ./flyover.sh status          which containers run, and where the store stands
#
# Flyover starts and stops no store itself. The RDF workflow works on a store
# that runs beside Flyover, started here, or on one elsewhere that
# FLYOVER_RDF_STORE_URL names. Which store runs beside it is the stack's
# Compose profile: GraphDB unless COMPOSE_PROFILES (see .env) or --store says
# otherwise. `--store none` starts Flyover alone, for an installation that
# has no use for an RDF store or has one elsewhere; a later `start` without
# it adds the store, and `stop --store` takes it away again, while Flyover
# keeps running.
#
# `start` never recreates or stops a store's container that exists, so a
# store other tools use keeps running; its data is kept under stores/rdf/.
set -eu

FLYOVER_URL="${FLYOVER_URL:-http://localhost:5000}"
# The container every store answers to, whichever one runs (see
# stores/rdf/compose.yml): an installation holds one store at a time.
STORE_CONTAINER="rdf-store"

cd "$(dirname "$0")"

say() {
  printf '%s\n' "$*"
}

fail() {
  printf 'flyover.sh: %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage: ./flyover.sh [start [--store NAME] [--build] [--pull always|missing|never]
                    | stop [--store | --all] | status]

  start    start Flyover and its RDF store (the default)
           --store NAME   the store to run: graphdb, qlever or rdf4j;
                          or none, for Flyover alone
  stop     stop Flyover; with --store the RDF store instead, with --all both
  status   which containers run, and where Flyover's store stands

On Windows, run it in WSL2 or Git Bash.
EOF
}

need_docker() {
  command -v docker >/dev/null 2>&1 ||
    fail "Docker is not installed: see https://docs.docker.com/get-docker/"
  docker info >/dev/null 2>&1 ||
    fail "Docker is not running: start Docker Desktop (or the Docker service) first."
  version=$(docker compose version --short 2>/dev/null) ||
    fail "Docker Compose v2 is missing: update Docker."
  version=${version#v}
  major=${version%%.*}
  rest=${version#*.}
  minor=${rest%%.*}
  case "$major$minor" in
    "" | *[!0-9]*) return 0 ;; # a version this cannot read: try anyway
  esac
  if [ "$major" -lt 2 ] || { [ "$major" -eq 2 ] && [ "$minor" -lt 20 ]; }; then
    fail "Docker Compose $version is too old: Flyover needs 2.20 or newer."
  fi
}

have_curl() {
  command -v curl >/dev/null 2>&1
}

# The stores this stack can run: its Compose profiles, one per line.
stores() {
  docker compose config --profiles
}

# The same, as a sentence reads them: "graphdb, qlever, rdf4j".
stores_listed() {
  stores | paste -s -d , - | sed 's/,/, /g'
}

# The services of the store the profile in use selects, one per line; none
# when the stack runs Flyover alone.
store_services() {
  docker compose config --services | grep -v -x flyover || true
}

# Every store's services count from here on, whichever profile is in use:
# for stopping and listing what an earlier `start --store` left running.
every_store() {
  COMPOSE_PROFILES=$(stores | paste -s -d , -)
  export COMPOSE_PROFILES
}

# The store whose container exists, when it is not the one the profile in
# use selects: its service's name, else nothing.
other_store() {
  have=$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.service" }}' \
    "$STORE_CONTAINER" 2>/dev/null) || return 0
  [ -n "$have" ] || return 0
  store_services | grep -q -x -- "$have" || printf '%s\n' "$have"
}

# Where Flyover says its store stands: state, then reason, one per line.
store_status() {
  answer=$(curl -fsS "$FLYOVER_URL/api/v1/project/store-status" 2>/dev/null) || return 1
  # A newline after each: seds differ on input that ends without one.
  printf '%s\n' "$answer" | sed -n 's/.*"state":"\([^"]*\)".*/\1/p'
  printf '%s\n' "$answer" | sed -n 's/.*"reason":"\([^"]*\)".*/\1/p'
}

describe_store() {
  have_curl || return 0
  lines=$(store_status) || {
    say "Flyover does not answer at $FLYOVER_URL."
    return 0
  }
  state=$(printf '%s\n' "$lines" | sed -n 1p)
  reason=$(printf '%s\n' "$lines" | sed -n 2p)
  case "$state" in
    waiting) say "Enter the RDF workflow there and choose a project, or continue without one: Flyover then says whether the store answers." ;;
    reachable) say "The RDF store answers." ;;
    none) say "The work in Flyover uses no database." ;;
    *) say "The RDF store: ${reason:-$state}" ;;
  esac
}

wait_for_flyover() {
  have_curl || return 0
  printf 'Waiting for Flyover'
  tries=0
  while ! curl -fsS -o /dev/null "$FLYOVER_URL/" 2>/dev/null; do
    tries=$((tries + 1))
    if [ "$tries" -ge 60 ]; then
      printf '\n'
      fail "Flyover did not answer within two minutes; see: docker compose logs flyover"
    fi
    printf '.'
    sleep 2
  done
  printf '\n'
}

start() {
  build=""
  pull=""
  store=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --build) build="--build" ;;
      --pull)
        [ $# -ge 2 ] || fail "--pull needs a policy: always, missing or never"
        pull="--pull=$2"
        shift
        ;;
      --pull=*) pull="$1" ;;
      --store)
        [ $# -ge 2 ] || fail "--store needs a name (see ./flyover.sh --help)"
        store="$2"
        shift
        ;;
      --store=*) store="${1#--store=}" ;;
      *) fail "start does not know $1 (see ./flyover.sh --help)" ;;
    esac
    shift
  done
  need_docker
  case "$store" in
    "") ;; # the one COMPOSE_PROFILES names: GraphDB, unless set otherwise
    none)
      COMPOSE_PROFILES=""
      export COMPOSE_PROFILES
      ;;
    *)
      stores | grep -q -x -- "$store" ||
        fail "there is no store named $store: choose $(stores_listed), or none"
      COMPOSE_PROFILES="$store"
      export COMPOSE_PROFILES
      ;;
  esac
  services=$(store_services)
  if [ -n "$services" ]; then
    other=$(other_store)
    [ -z "$other" ] ||
      fail "this installation already has another RDF store (${other#rdf-store-}), and it holds one at a time. Take that one down first, with: COMPOSE_PROFILES=${other#rdf-store-} docker compose down (its data stays under stores/rdf/)."
  fi
  # Every container of this profile; the ones that exist stay as they are.
  # shellcheck disable=SC2086 # empty options must vanish
  docker compose create --no-recreate $build $pull
  # Flyover, anew when its image or its settings changed.
  # shellcheck disable=SC2086
  docker compose up -d $build $pull flyover
  # The store, as it is.
  [ -z "$services" ] || docker compose start
  wait_for_flyover
  say "Flyover runs at $FLYOVER_URL"
  if [ -n "$services" ]; then
    say "Its RDF store runs beside it; a store that just started may need a minute before it answers."
  else
    say "No RDF store was started. The RDF workflow needs one: here (./flyover.sh start), or elsewhere (FLYOVER_RDF_STORE_URL)."
  fi
}

stop() {
  what="flyover"
  while [ $# -gt 0 ]; do
    case "$1" in
      --all) what="all" ;;
      --store) what="store" ;;
      *) fail "stop does not know $1 (see ./flyover.sh --help)" ;;
    esac
    shift
  done
  need_docker
  case "$what" in
    all)
      every_store
      # `stop` keeps the containers and their data.
      docker compose stop
      say "Flyover and the RDF store have stopped. Start them again with: ./flyover.sh start"
      ;;
    store)
      every_store
      # shellcheck disable=SC2046 # one word per service
      docker compose stop $(store_services)
      say "The RDF store has stopped; Flyover keeps running. Start the store again with: ./flyover.sh start"
      ;;
    *)
      docker compose stop flyover
      say "Flyover has stopped; the RDF store keeps running for anything else that uses it."
      say "To stop it too: ./flyover.sh stop --all"
      ;;
  esac
}

status() {
  need_docker
  every_store
  docker compose ps -a
  say ""
  describe_store
}

command="${1:-start}"
if [ $# -gt 0 ]; then
  shift
fi
case "$command" in
  start) start "$@" ;;
  stop) stop "$@" ;;
  status) status ;;
  -h | --help | help) usage ;;
  *)
    usage >&2
    exit 2
    ;;
esac
