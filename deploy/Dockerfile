FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS build
ENV DEBIAN_FRONTEND=noninteractive
# Seed trust without relying on a mutable package repository or certificates in
# the minimal base image. BuildKit verifies this download before extraction.
ADD --checksum=sha256:6feae1120bdccd6ed2c8895b965f83868e6d9bbe02ea95a37c1546ac86608364 https://snapshot.ubuntu.com/ubuntu/20261206T000000Z/pool/main/c/ca-certificates/ca-certificates_20261130ubuntu0.24.04.1_all.deb /tmp/bootstrap-ca.deb
RUN dpkg-deb -x /tmp/bootstrap-ca.deb / \
    && mkdir -p /etc/ssl/certs \
    && cat /usr/share/ca-certificates/mozilla/*.crt > /etc/ssl/certs/ca-certificates.crt
COPY deploy/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake ninja-build pkg-config libgrpc++-dev=1.51.1-4.1build5 \
    protobuf-compiler-grpc=1.51.1-4.1build5 libprotobuf-dev protobuf-compiler \
    libopencv-core-dev=4.6.0+dfsg-13.1ubuntu1 libopencv-imgproc-dev=4.6.0+dfsg-13.1ubuntu1 \
    libopencv-imgcodecs-dev=4.6.0+dfsg-13.1ubuntu1 nlohmann-json3-dev=3.11.3-1 \
    prometheus-cpp-dev=1.0.2-2build2 libgtest-dev python3 python3-matplotlib ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY CMakeLists.txt ./
COPY proto proto
COPY src src
COPY tests tests
COPY tools tools
COPY bench bench
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --parallel 2 \
    && ctest --test-dir build --output-on-failure \
    && python3 tools/make_demo_corpus.py /app/corpus \
    && dpkg-query -W > /app/build/dependency-versions.txt
COPY deploy deploy
# Keep runtime dependency resolution identical to the build environment initially.
# A smaller runtime image can follow after measuring the working deployment.
RUN useradd --uid 10001 --no-create-home app
USER 10001:10001
CMD ["/app/build/thumbnail_proxy", "/app/deploy/proxy.json"]

