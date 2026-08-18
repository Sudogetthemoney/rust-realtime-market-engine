# Neuro-Surgeon Bybit — multi-stage build. Final image: debian-slim + release binary.
# Сборка: из корня neuro_surgeon: docker build -f Dockerfile -t neuro_surgeon_bybit:latest .
#
# Важно: копируем весь rust/ (не только src/), иначе при появлении build.rs/proto/и т.д. образ
# соберётся со старым деревом. CACHE_BUST пробивает кэш слоёв, если compose «думает», что ничего не менялось.

# Build stage
FROM rust:1-bookworm AS build
WORKDIR /build

COPY rust/ ./
# Пробой кэша (передавайте из CI/деплоя: --build-arg CACHE_BUST=$(date +%s))
ARG CACHE_BUST=0
RUN echo "CACHE_BUST=${CACHE_BUST}"

RUN cargo build --release --bin neuro_surgeon_bybit --bin trade_expectancy --bin trade_cost_audit

# Run stage: минимальный образ
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*

COPY --from=build /build/target/release/neuro_surgeon_bybit /app/neuro_surgeon_bybit
COPY --from=build /build/target/release/trade_expectancy /app/trade_expectancy
COPY --from=build /build/target/release/trade_cost_audit /app/trade_cost_audit
RUN mkdir -p /app/data

# Секреты и флаги НЕ вшиваются в образ: передаются через env_file: .env и environment в docker-compose.
# Не копируйте .env в Dockerfile — только монтируйте или пробрасывайте на этапе запуска.
# Рабочая директория: trades_history.json, health.check, session_stats.log при bind-mount ./data_ns_bybit_of.
ENV RUST_LOG=info
WORKDIR /app/data
ENTRYPOINT ["/app/neuro_surgeon_bybit"]
