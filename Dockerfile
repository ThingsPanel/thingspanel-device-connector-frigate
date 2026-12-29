FROM --platform=$BUILDPLATFORM golang:1.26.2-alpine AS compiler
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
ARG TARGETOS=linux
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -buildvcs=false -ldflags='-s -w' -o /frigate-connector .
RUN mkdir -p /state && chown 65534:65534 /state
FROM scratch
COPY --from=compiler /frigate-connector /app
COPY --from=compiler --chown=65534:65534 /state /data
COPY --from=compiler /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY licenses/ /licenses/
COPY LICENSE THIRD_PARTY_NOTICES.md /licenses/
USER 65534:65534
ENV FRIGATE_STATE_DIR=/data
EXPOSE 9001
ENTRYPOINT ["/app"]
