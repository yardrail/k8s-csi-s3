FROM --platform=$BUILDPLATFORM golang:1.25.9-alpine AS gobuild
ARG TARGETOS TARGETARCH

WORKDIR /build
ADD go.mod go.sum /build/
RUN go mod download -x
ADD cmd /build/cmd
ADD pkg /build/pkg
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -ldflags '-extldflags "-static"' -o ./s3driver ./cmd/s3driver

# gcsfuse publishes only packages. Its binary is statically linked, so the one
# from the .deb runs on alpine and, copied to the plugin directory, on the host.
FROM alpine:latest AS gcsfuse
RUN apk add --no-cache binutils
ARG TARGETARCH
ARG GCSFUSE_VERSION=3.11.7
ARG GCSFUSE_SHA256_AMD64=b0da832f0fbf9fedb1a60096b2a34b30c7661a7b5b1de274459ad27b3e46333e
ARG GCSFUSE_SHA256_ARM64=3207b07bcf3455eef64818362910d146bbdc49b498aad4f6249d7464b913d33c
ADD https://github.com/GoogleCloudPlatform/gcsfuse/releases/download/v${GCSFUSE_VERSION}/gcsfuse_${GCSFUSE_VERSION}_${TARGETARCH}.deb /tmp/gcsfuse.deb
RUN case "${TARGETARCH}" in \
        amd64) sum="${GCSFUSE_SHA256_AMD64}" ;; \
        arm64) sum="${GCSFUSE_SHA256_ARM64}" ;; \
        *) echo "no gcsfuse package for ${TARGETARCH}" >&2; exit 1 ;; \
    esac && \
    echo "${sum}  /tmp/gcsfuse.deb" | sha256sum -c - && \
    mkdir /out && cd /out && \
    ar p /tmp/gcsfuse.deb data.tar.xz | tar -xJ ./usr/bin/gcsfuse && \
    chmod 755 /out/usr/bin/gcsfuse

FROM alpine:latest
LABEL maintainers="Vitaliy Filippov <vitalif@yourcmc.ru>"
LABEL description="csi-s3 slim image"

RUN apk add --no-cache fuse mailcap rclone
RUN apk add --no-cache -X http://dl-cdn.alpinelinux.org/alpine/edge/community s3fs-fuse

ARG TARGETARCH
ARG GEESEFS_VERSION=v0.43.9
ADD https://github.com/yandex-cloud/geesefs/releases/download/${GEESEFS_VERSION}/geesefs-linux-${TARGETARCH} /usr/bin/geesefs
RUN chmod 755 /usr/bin/geesefs

COPY --from=gcsfuse /out/usr/bin/gcsfuse /usr/bin/gcsfuse

COPY --from=gobuild /build/s3driver /s3driver
ENTRYPOINT ["/s3driver"]
