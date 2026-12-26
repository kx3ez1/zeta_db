# Build stage
FROM alpine:3.19 AS builder
RUN apk add --no-cache clang compiler-rt lld musl-dev cmake make libucontext-dev jemalloc-dev

COPY . /app/
WORKDIR /app

# Tests are not needed for the shipped binary; skip fetching Google Test
RUN rm -rf build && cmake -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ -DBUILD_TESTING=OFF -B build -S . && cmake --build build

# Runtime stage
FROM alpine:3.19
RUN apk add --no-cache libucontext jemalloc \
    && addgroup -S zeta \
    && adduser -S -G zeta zeta \
    && mkdir -p /app/data \
    && chown -R zeta:zeta /app

WORKDIR /app
COPY --from=builder /app/build/zeta_db /app/zeta_db

USER zeta

EXPOSE 8080
VOLUME ["/app/data"]

HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 \
    CMD wget -q --no-verbose --tries=1 --spider http://127.0.0.1:8080/metrics || exit 1

CMD ["./zeta_db"]
