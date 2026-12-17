FROM golang:1.26-alpine AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY go.mod go.sum main.go telegram.go subscriptions.go health.go store.go delivery.go ./
RUN CGO_ENABLED=1 go build -tags "netgo osusergo sqlite_omit_load_extension" -trimpath -ldflags="-s -w -linkmode external -extldflags -static" -o /ntfy2other .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /ntfy2other /ntfy2other
ENV DB_PATH=/data/ntfy2other.db
USER 65532:65532
ENTRYPOINT ["/ntfy2other", "-config", "/settings/config.json", "-serve-health"]
