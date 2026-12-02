FROM debian:trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential autoconf automake libtool pkg-config libcrypto++-dev \
    libcurl4-openssl-dev libfuse-dev libzstd-dev zlib1g-dev
WORKDIR /src
COPY . .
RUN bash switch_build.sh server && autoreconf -fi \
    && ./configure --prefix=/usr --localstatedir=/var --with-mountvhd \
    && make -j2 urbackupsrv urbackup_snapshot_helper \
        CRYPTOPP_LIBS="$(g++ -print-file-name=libcrypto++.a)" \
    && test -s urbackupcommon/urbackupsrv-CompressedPipeZstd.o \
    && strip urbackupsrv \
    && cp urbackupsrv urbackup_snapshot_helper /

FROM uroni/urbackup-server:2.5.x-zfs@sha256:b4ced89a0de1dbf29b6a4e410f5b3783ce5baa258ac1eb100632a56c9f0d8763
LABEL org.opencontainers.image.source="https://github.com/jftkcs/urbackup_backend_2.5.33_zfspatch"
COPY --from=build /urbackupsrv /urbackup_snapshot_helper /tmp/
RUN set -eu; \
    dpkg-query -W -f='${Version}' urbackup-server | grep '^2\.5\.38'; \
    for binary in urbackupsrv urbackup_snapshot_helper; do \
        target="$(command -v "$binary")"; \
        chown --reference="$target" "/tmp/$binary"; \
        chmod --reference="$target" "/tmp/$binary"; \
        mv "/tmp/$binary" "$target"; \
    done
