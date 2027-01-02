# Always build on the machine's own platform and let Go cross-compile. Building
# for another platform under emulation takes many times longer.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
WORKDIR /src
# Built before GOOS and GOARCH are set, because it has to run here.
RUN GOBIN=/usr/local/bin go install github.com/google/go-licenses/v2@v2.0.1
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG TARGETOS TARGETARCH
ENV CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH
RUN go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/tp-archiver ./cmd/tp-archiver
# The licenses of Go and of the dependencies require their notices to ship with
# the binary. The dependencies differ between platforms, which go-licenses sees
# from GOOS and GOARCH. It cannot classify one of Thrift's notices, so copy those
# directly.
RUN go-licenses save ./cmd/tp-archiver \
      --ignore github.com/tupora/tp-archiver --ignore github.com/apache/thrift \
      --save_path /out/licenses \
    && mkdir -p /out/licenses/github.com/apache/thrift /out/licenses/go.dev \
    && cp "$(go env GOROOT)/LICENSE" /out/licenses/go.dev/ \
    && cd "$(go list -m -f '{{.Dir}}' github.com/apache/thrift)" \
    && cp LICENSE NOTICE /out/licenses/github.com/apache/thrift/

# The contents of a release archive. scripts/release.sh exports this stage for
# each platform.
FROM scratch AS archive
COPY --from=build /out/ /
COPY LICENSE.md README.md /

FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.source=https://github.com/tupora/tp-archiver
COPY --from=build /out/tp-archiver /usr/local/bin/tp-archiver
COPY --from=build /out/licenses /licenses
COPY LICENSE.md /licenses/tp-archiver/LICENSE.md
ENTRYPOINT ["tp-archiver"]
