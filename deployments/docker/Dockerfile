FROM golang:1.26.11-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS toolchain
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
WORKDIR /src

FROM toolchain AS build
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN --mount=type=cache,target=/root/.cache/go-build go build -trimpath -o /out/api ./cmd/api && go build -trimpath -o /out/maintenance ./cmd/maintenance-worker
RUN --mount=type=cache,target=/root/.cache/go-build go build -trimpath -o /out/media-worker ./cmd/media-worker

FROM toolchain AS migration-build
RUN GOBIN=/out go install -trimpath -tags 'no_clickhouse no_libsql no_mssql no_mysql no_sqlite3 no_vertica no_ydb' github.com/pressly/goose/v3/cmd/goose@v3.30.2

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS runtime
USER 65532:65532

FROM runtime AS migrate
COPY --from=migration-build /out/goose /usr/local/bin/goose
COPY migrations /migrations
ENV GOOSE_DRIVER=postgres GOOSE_MIGRATION_DIR=/migrations
ENTRYPOINT ["/usr/local/bin/goose"]
CMD ["up"]

FROM runtime AS maintenance
COPY --from=build /out/maintenance /usr/local/bin/maintenance
ENTRYPOINT ["/usr/local/bin/maintenance"]

FROM runtime AS image-worker
USER root
RUN apk add --no-cache vips-tools=8.18.2-r0
COPY --from=build /out/media-worker /usr/local/bin/media-worker
USER 65532:65532
ENV MEDIA_KIND=image VIPS_CONCURRENCY=1 MALLOC_ARENA_MAX=2
ENTRYPOINT ["/usr/local/bin/media-worker"]

FROM image-worker AS video-worker
USER root
RUN apk add --no-cache ffmpeg=8.1.3-r0
USER 65532:65532
ENV MEDIA_KIND=video

FROM runtime AS api
COPY --from=build /out/api /usr/local/bin/api
EXPOSE 8080 8081
ENTRYPOINT ["/usr/local/bin/api"]
