FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum main.go telegram.go subscriptions.go health.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ntfy2other .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /ntfy2other /ntfy2other
USER 65532:65532
ENTRYPOINT ["/ntfy2other", "-config", "/settings/config.json", "-serve-health"]
