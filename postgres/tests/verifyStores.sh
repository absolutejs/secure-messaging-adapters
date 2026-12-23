set -eu
pg=$(docker run --rm -d --cpus 1 --memory 320m --memory-swap 320m --tmpfs /var/lib/postgresql:rw,size=150m -e POSTGRES_PASSWORD=$(openssl rand -hex 20) -p 127.0.0.1::5432 postgres:18-alpine -c shared_buffers=16MB -c max_connections=30)
redis=""
witness=""
trap 'if [ -n "$witness" ];then docker stop -t 4 "$witness" >/dev/null;fi; docker stop -t 4 "$pg" >/dev/null; if [ -n "$redis" ];then docker stop -t 4 "$redis" >/dev/null;fi' EXIT
witness=$(docker run --rm -d --cpus 1 --memory 320m --memory-swap 320m --tmpfs /var/lib/postgresql:rw,size=150m -e POSTGRES_PASSWORD=$(openssl rand -hex 20) -p 127.0.0.1::5432 postgres:18-alpine -c shared_buffers=16MB -c max_connections=30)
redis=$(docker run --rm -d --cpus 0.5 --memory 96m --memory-swap 96m -p 127.0.0.1::6379 redis:8-alpine redis-server --appendonly yes --appendfsync everysec)
for i in {1..40};do if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -q;then break;fi;sleep 1;done
export SECURE_MESSAGING_TEST_POSTGRES_URL="postgres://postgres:$(docker exec "$pg" printenv POSTGRES_PASSWORD)@127.0.0.1:$(docker port "$pg" 5432/tcp|cut -d: -f2)/postgres"
export SECURE_MESSAGING_TEST_REDIS_URL="redis://127.0.0.1:$(docker port "$redis" 6379/tcp|cut -d: -f2)"
for i in {1..40};do if docker exec "$witness" pg_isready -h 127.0.0.1 -U postgres -q;then break;fi;sleep 1;done
export SECURE_MESSAGING_TEST_CHECKPOINT_URL="postgres://postgres:$(docker exec "$witness" printenv POSTGRES_PASSWORD)@127.0.0.1:$(docker port "$witness" 5432/tcp|cut -d: -f2)/postgres"
bun postgres/tests/restore.ts baseline
docker exec "$pg" pg_dump -U postgres -Fc -f /tmp/backup.dump postgres
bun postgres/tests/restore.ts advance
docker exec "$pg" createdb -U postgres restored
docker exec "$pg" pg_restore -U postgres -d restored /tmp/backup.dump
SECURE_MESSAGING_TEST_POSTGRES_URL="${SECURE_MESSAGING_TEST_POSTGRES_URL%/*}/restored" bun postgres/tests/restore.ts restored
bun test postgres/tests redis/tests conformance/tests
