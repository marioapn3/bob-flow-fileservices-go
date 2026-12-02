.PHONY: check dev-key smoke integration integration-mongo recovery load rollout nestjs-check

check:
	test -z "$$(gofmt -l cmd internal tests)"
	go mod verify
	go vet ./...
	go test -race ./...
	sh tests/architecture.sh

dev-key: .local/jwt-public.pem .local/service-public.pem

.local/%-public.pem:
	mkdir -p .local
	umask 077 && openssl genrsa -out .local/$*-private.pem 2048
	openssl rsa -in .local/$*-private.pem -pubout -out $@
	chmod 0644 $@

smoke:
	curl -fsS http://127.0.0.1:8080/health/live
	curl -fsS http://127.0.0.1:8080/health/ready
	curl -fsS http://127.0.0.1:8081/metrics | grep '^blob_flow_http_request_duration_seconds_count'
	test "$$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/metrics)" = 404
	test "$$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/v1/files)" = 401

integration:
	BLOB_FLOW_INTEGRATION_DB=postgres BLOB_FLOW_INTEGRATION=1 go test -count=1 ./tests/integration
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U blob_migration -d blob_flow < tests/integration/assert_jobs.sql

integration-mongo:
	BLOB_FLOW_INTEGRATION_DB=mongodb BLOB_FLOW_INTEGRATION=1 go test -count=1 ./tests/integration

recovery:
	BLOB_FLOW_RECOVERY=1 BLOB_FLOW_INTEGRATION=1 go test -count=1 -v ./tests/integration -run '^TestRecovery$$'

load:
	BLOB_FLOW_LOAD=1 BLOB_FLOW_INTEGRATION=1 go test -count=1 -v ./tests/integration -run '^TestLocalLoad$$'

rollout:
	BLOB_FLOW_INTEGRATION=1 go test -count=1 -v ./tests/integration -run '^TestRollout$$'

nestjs-check:
	node --experimental-strip-types --disable-warning=ExperimentalWarning --test integrations/nestjs/blob-flow.test.mts
