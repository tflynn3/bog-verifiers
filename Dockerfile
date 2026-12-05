FROM golang:1.27-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS toolchain
ENV GOWORK=off GOTOOLCHAIN=local GOPROXY=off LC_ALL=C.UTF-8

FROM toolchain AS bog-v02
RUN git clone -q --depth 1 --branch v0.2.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 73ab42cd636a4b87e75656ca05776f20704dcaf0 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v0.2.0 ./cmd/bog

FROM toolchain AS bog-v123
RUN git clone -q --depth 1 --branch v1.23.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 2f0d680d724b01419af060fe51fbedc4eca44d7d \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v1.23.0 ./cmd/bog

FROM toolchain AS bog-v21
RUN git clone -q --depth 1 --branch v2.1.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = b264e166254f057705cea4f74f384436d6077899 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v2.1.0 ./cmd/bog

FROM toolchain AS bog-v54
RUN git clone -q --depth 1 --branch v5.4.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 35a6a14e2fa811b13e299979dea39969f8474d3e \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v5.4.0 ./cmd/bog

FROM toolchain AS bog-v61
RUN git clone -q --depth 1 --branch v6.1.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = e73c390adf2d80e3f7d6738798b884a1a8b472ca \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v6.1.0 ./cmd/bog

FROM toolchain AS bog-v62
RUN git clone -q --depth 1 --branch v6.2.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 4506ec8a6e0efc07ef388d45a73b892d2f80a64e \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v6.2.0 ./cmd/bog

FROM toolchain AS bog-v63
RUN git clone -q --depth 1 --branch v6.3.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 42b69a21b4f7e84e42b22316444ec693a0b51702 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v6.3.0 ./cmd/bog

FROM toolchain AS bog-v70
RUN git clone -q --depth 1 --branch v7.0.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 9b0c5c3ec9c0cc758373f637cb6a12e7af6d3bff \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v7.0.0 ./cmd/bog

FROM toolchain AS bog-v71
RUN git clone -q --depth 1 --branch v7.1.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = faae5e97e772201f796fd4ba8b5ae11e33cda8fa \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v7.1.0 ./cmd/bog

FROM toolchain AS bog-v72
RUN git clone -q --depth 1 --branch v7.2.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 986001571e80dcd8667ba7095c4c3c08d5cffaf7 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v7.2.0 ./cmd/bog

FROM toolchain AS bog-75-baseline
RUN git clone -q --depth 1 --branch v7.4.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = fba6edc73c90d99988d1ef2af14fcbacb4d9f51a \
    && go build -mod=readonly -trimpath -o /bog-7.5-baseline ./cmd/bog

FROM toolchain AS bog-v75
RUN git clone -q --depth 1 --branch v7.5.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 276bc9b1bd53949687565f004130e51c95028666 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v7.5.0 ./cmd/bog

FROM toolchain AS bog-v80
RUN git clone -q --depth 1 --branch v8.0.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 814789a1d1513ef059edf9dfbd12417124a1ed8c \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v8.0.0 ./cmd/bog

FROM toolchain AS bog-v81
RUN git clone -q --depth 1 --branch v8.1.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 7974e6b6ae45b32f1bd79d62dc0803056ccbe7c2 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v8.1.0 ./cmd/bog

FROM toolchain AS bog-v82
RUN git clone -q --depth 1 --branch v8.2.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = aec6c294dcf4f4ade473842e3984bd848f25a26d \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v8.2.0 ./cmd/bog

FROM toolchain AS bog-83-tail
COPY journeys/8.3/tail_probe.go /tail_probe.go
RUN go build -trimpath -o /bog-83-tail /tail_probe.go

FROM toolchain AS sqlite-75
RUN apt-get update && apt-get install -y --no-install-recommends unzip \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL --retry 3 https://www.sqlite.org/2022/sqlite-amalgamation-3400100.zip -o /sqlite.zip \
    && printf '%s  %s\n' 49112cc7328392aa4e3e5dae0b2f6736d0153430143d21f69327788ff4efe734 /sqlite.zip | sha256sum -c - \
    && unzip -q /sqlite.zip -d /sqlite
WORKDIR /sqlite/sqlite-amalgamation-3400100
RUN cc -O2 -DSQLITE_ENABLE_FTS5 -o /sqlite3-7.5 shell.c sqlite3.c -ldl -lpthread -lm \
    && test "$(/sqlite3-7.5 -batch -bail :memory: \
        "CREATE VIRTUAL TABLE probe USING fts5(line,tokenize='trigram case_sensitive 1'); SELECT sqlite_version();")" = 3.40.1

FROM toolchain AS raw-search-tools
RUN set -eu; \
    case "$(dpkg --print-architecture)" in \
      amd64) target=x86_64-unknown-linux-musl; sha=4cf9f2741e6c465ffdb7c26f38056a59e2a2544b51f7cc128ef28337eeae4d8e ;; \
      arm64) target=aarch64-unknown-linux-gnu; sha=c827481c4ff4ea10c9dc7a4022c8de5db34a5737cb74484d62eb94a95841ab2f ;; \
      *) exit 2 ;; \
    esac; \
    mkdir /tools /zstd-src; \
    curl -fsSL --retry 3 "https://github.com/BurntSushi/ripgrep/releases/download/14.1.1/ripgrep-14.1.1-$target.tar.gz" -o /rg.tar.gz; \
    printf '%s  %s\n' "$sha" /rg.tar.gz | sha256sum -c -; \
    tar -xzf /rg.tar.gz -O "ripgrep-14.1.1-$target/rg" > /tools/rg; \
    chmod 0755 /tools/rg; \
    curl -fsSL --retry 3 "https://codeload.github.com/facebook/zstd/tar.gz/refs/tags/v1.5.7" -o /zstd.tar.gz; \
    printf '%s  %s\n' 37d7284556b20954e56e1ca85b80226768902e2edabd3b649e9e72c0c9012ee3 /zstd.tar.gz | sha256sum -c -; \
    tar -xzf /zstd.tar.gz --strip-components=1 -C /zstd-src; \
    make -C /zstd-src/programs -j2 zstd HAVE_ZLIB=0 HAVE_LZMA=0 HAVE_LZ4=0; \
    install -m 0755 /zstd-src/programs/zstd /tools/zstd

FROM toolchain AS victoria-logs
RUN set -eu; \
    arch="$(dpkg --print-architecture)"; \
    case "$arch" in \
      amd64) sha=de97e0adeca3514fb6f71e8cbdd60a81736a2352734d237c7393e160eda68111 ;; \
      arm64) sha=6a59e85ad50f6147282d84587586ce988debf333a263d957efd6045a968b12a7 ;; \
      *) exit 2 ;; \
    esac; \
    curl -fsSL --retry 3 "https://github.com/VictoriaMetrics/VictoriaLogs/releases/download/v1.55.0/victoria-logs-linux-$arch-v1.55.0.tar.gz" -o /victoria.tar.gz; \
    printf '%s  %s\n' "$sha" /victoria.tar.gz | sha256sum -c -; \
    tar -xzf /victoria.tar.gz -O victoria-logs-prod > /victoria-logs-1.55.0; \
    chmod 0755 /victoria-logs-1.55.0

FROM toolchain AS loghub
# Build from checksum-verified local excerpts so a Zenodo outage cannot block the verifier image.
RUN apt-get update && apt-get install -y --no-install-recommends zstd \
    && rm -rf /var/lib/apt/lists/*
COPY infrastructure/loghub-fixtures.tar.gz /fixtures/
RUN mkdir /loghub \
    && printf '%s  %s\n' 06250e159a71a4763ef5debfd8fc5e39be0b616b1b4a6419daec644ee34f33ae /fixtures/loghub-fixtures.tar.gz | sha256sum -c - \
    && tar -xzf /fixtures/loghub-fixtures.tar.gz -C /loghub \
    && printf '%s  %s\n' ba6206c297c6c119b51a652ac45aa2d30708574aea3347da5723ec46ab207d99 /loghub/loghub-6.0.ndjson \
        | sha256sum -c - \
    && zstd -q -T1 -19 /loghub/loghub-6.1.log -o /loghub/loghub-6.1-level19.zst \
    && zstd -q -T1 -3 /loghub/loghub-6.1.log -o /loghub/loghub-6.1-level3.zst \
    && rm /loghub/loghub-6.1.log

FROM toolchain AS bog-81-fixtures
COPY --from=raw-search-tools /tools/zstd /usr/local/bin/zstd
COPY journeys/8.1/fixture.py /fixture/journeys/8.1/fixture.py
COPY infrastructure/build_bog_8_1.py /fixture/infrastructure/build_bog_8_1.py
RUN python3 -B /fixture/infrastructure/build_bog_8_1.py /archives /usr/local/bin/zstd

FROM toolchain AS bog-83-loghub
# These prefixes were extracted by build_bog_8_3.py after verifying the upstream archives.
COPY infrastructure/loghub-8.3-prefixes.tar.gz /fixture-builder/
COPY journeys/8.3/build_mixed_loghub.py journeys/8.3/fixture.py /fixture-builder/
RUN mkdir /loghub-inputs /fixtures \
    && printf '%s  %s\n' 4e9ad5e7afc351aa1eb292104bee0bdf06a299ede050d8cb0d8ac1c602a2f323 /fixture-builder/loghub-8.3-prefixes.tar.gz | sha256sum -c - \
    && tar -xzf /fixture-builder/loghub-8.3-prefixes.tar.gz -C /loghub-inputs \
    && python3 -B /fixture-builder/build_mixed_loghub.py /loghub-inputs /fixtures/mixed-loghub.ndjson \
    && printf '%s  %s\n' 11897126c0fe855fcb7de239bfefc96945e304ed41a809daa05a2db8300de32e /fixtures/mixed-loghub.ndjson | sha256sum -c -

FROM toolchain AS bog-v83
RUN git clone -q --depth 1 --branch v8.3.0 https://github.com/tflynn3/bog.git /baseline
WORKDIR /baseline
RUN test "$(git rev-parse HEAD)" = 6142cc3634f465be06a71244073ab1aefbe39b11 \
    && go build -buildvcs=true -mod=readonly -trimpath -o /bog-v8.3.0 ./cmd/bog

FROM bog-83-loghub AS bog-84-loghub
COPY --from=bog-v83 /baseline/bench/retained-history/mixed-loghub-fixture.py /fixture-builder/
RUN python3 -B /fixture-builder/mixed-loghub-fixture.py /loghub-inputs /fixtures/loghub-84-default.ndjson \
    && python3 -B /fixture-builder/mixed-loghub-fixture.py /loghub-inputs /fixtures/loghub-84-dec03.ndjson --day 2026-12-03 \
    && python3 -B /fixture-builder/mixed-loghub-fixture.py /loghub-inputs /fixtures/loghub-84-dec04.ndjson --day 2026-12-04 \
    && cd /fixtures \
    && printf '%s  %s\n' \
        74506c99456e685f62381259f6e9b46638117b3bedb0368f1966084f752dee13 loghub-84-default.ndjson \
        20e728654759b6067dda01ff9641f25c6669fc3fc5e1d27770f4d79fb1500a28 loghub-84-dec03.ndjson \
        a1bfd517cfa404587c5298a0f19971dcb8506cf939ab872b8447396d6abd2d43 loghub-84-dec04.ndjson \
        | sha256sum -c -

FROM toolchain AS bog-84-duckdb
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip \
    && /usr/bin/python3 -m pip install --no-cache-dir --only-binary=:all: --target /duckdb duckdb==1.4.3 \
    && case "$(dpkg --print-architecture)" in amd64) arch=amd64 ;; arm64) arch=arm64 ;; *) exit 2 ;; esac \
    && curl -fsSL --retry 3 "https://extensions.duckdb.org/v1.4.3/linux_$arch/httpfs.duckdb_extension.gz" -o /httpfs.gz \
    && gzip -dc /httpfs.gz > /httpfs.duckdb_extension \
    && PYTHONPATH=/duckdb /usr/bin/python3 -c 'import duckdb; duckdb.connect().execute("LOAD '\''/httpfs.duckdb_extension'\''")'

FROM toolchain AS bog-blackbox
LABEL org.opencontainers.image.title="bog-verifiers"
WORKDIR /verifier
RUN apt-get update && apt-get install -y --no-install-recommends chromium fonts-liberation ripgrep sqlite3 systemd systemd-journal-remote zstd \
    && ln -s /lib/systemd/systemd-journal-remote /usr/local/bin/systemd-journal-remote \
    && rm -rf /var/lib/apt/lists/*
# Release 4.3 exercises the real default journal in the verifier's isolated filesystem.
RUN machine_id=22222222222222222222222222222222 \
    && journal_dir="/var/log/journal/$machine_id" \
    && printf '%s\n' "$machine_id" > /etc/machine-id \
    && install -d -m 0700 -o 65532 -g 65532 "$journal_dir" \
    && printf '%s\n' '__REALTIME_TIMESTAMP=1767312001000000' '__MONOTONIC_TIMESTAMP=1000000' \
        '_BOOT_ID=11111111111111111111111111111111' 'MESSAGE=default journal record 1' '' \
        | systemd-journal-remote --split-mode=none --output="$journal_dir/system.journal" - \
    && chown 65532:65532 "$journal_dir/system.journal" \
    && chmod 0600 "$journal_dir/system.journal"
# Verifier Jobs run with a 1-CPU limit. Compiling the standard library from a cold cache
# on every Job pushed `go build ./cmd/bog` past its timeout under load, so bake a warm
# cache built with the same -trimpath flag verify.py uses. Bog has no module dependencies.
RUN mkdir -p /verifier/gocache && GOCACHE=/verifier/gocache go build -trimpath std \
    && chown -R 65532:65532 /verifier/gocache
COPY verify.sh verify.py journeys.py /verifier/
COPY infrastructure/bog83_j1.py /verifier/infrastructure/
COPY journeys/ /verifier/journeys/
COPY --from=bog-v02 /bog-v0.2.0 /verifier/bog-v0.2.0
COPY --from=bog-v123 /bog-v1.23.0 /verifier/bog-v1.23.0
COPY --from=bog-v21 /bog-v2.1.0 /verifier/bog-v2.1.0
COPY --from=bog-v54 /bog-v5.4.0 /verifier/bog-v5.4.0
COPY --from=bog-v61 /bog-v6.1.0 /verifier/bog-v6.1.0
COPY --from=bog-v62 /bog-v6.2.0 /verifier/bog-v6.2.0
COPY --from=bog-v63 /bog-v6.3.0 /verifier/bog-v6.3.0
COPY --from=bog-v70 /bog-v7.0.0 /verifier/bog-v7.0.0
COPY --from=bog-v71 /bog-v7.1.0 /verifier/bog-v7.1.0
COPY --from=bog-v72 /bog-v7.2.0 /verifier/bog-v7.2.0
COPY --from=bog-75-baseline /bog-7.5-baseline /verifier/bog-7.5-baseline
COPY --from=bog-v75 /bog-v7.5.0 /verifier/bog-v7.5.0
COPY --from=bog-v80 /bog-v8.0.0 /verifier/bog-v8.0.0
COPY --from=bog-v81 /bog-v8.1.0 /verifier/bog-v8.1.0
COPY --from=bog-v82 /bog-v8.2.0 /verifier/bog-v8.2.0
COPY --from=bog-83-tail /bog-83-tail /verifier/bog-83-tail
COPY --from=sqlite-75 /sqlite3-7.5 /verifier/sqlite3-7.5
COPY --from=raw-search-tools /tools/ /verifier/7.3-bin/
COPY --from=victoria-logs /victoria-logs-1.55.0 /usr/local/bin/victoria-logs-1.55.0
COPY corpus/ /verifier/corpus/
COPY --from=loghub /loghub/ /verifier/corpus/
COPY --from=bog-81-fixtures /archives/ /verifier/corpus/
COPY probes/ /verifier/probes/
COPY --from=bog-84-loghub /fixtures/ /fixtures/
COPY --from=bog-v83 /bog-v8.3.0 /verifier/bog-v8.3.0
COPY --from=bog-84-duckdb /duckdb/ /verifier/duckdb/
COPY --from=bog-84-duckdb /httpfs.duckdb_extension /verifier/httpfs.duckdb_extension
RUN python3 -B /verifier/journeys/7.1/fixture.py > /verifier/corpus/bog-7.1-history.ndjson
RUN python3 -B /verifier/journeys/7.2/dataset.py /verifier/corpus \
    && zstd -q -T1 -3 /verifier/corpus/bog-7.2-comparators.ndjson -o /verifier/corpus/bog-7.2-comparators-level3.zst \
    && zstd -q -T1 -19 /verifier/corpus/bog-7.2-comparators.ndjson -o /verifier/corpus/bog-7.2-comparators-level19.zst \
    && rm /verifier/corpus/bog-7.2-comparators.ndjson
RUN chmod 0755 /verifier/verify.sh && command -v git && command -v python3 && command -v timeout && command -v du && command -v sha256sum \
    && command -v chromium && command -v zstd && test -x /verifier/bog-v0.2.0 && test -x /verifier/bog-v1.23.0 \
    && test -x /verifier/bog-v2.1.0 && test -x /verifier/bog-v5.4.0 && test -x /verifier/bog-v6.1.0 \
    && test -x /verifier/bog-v6.2.0 && test -x /verifier/bog-v6.3.0 && test -x /verifier/bog-v7.0.0 \
    && test -x /verifier/bog-v7.1.0 && test -x /verifier/bog-v7.2.0 \
    && test -x /verifier/bog-7.5-baseline && test -x /verifier/bog-v7.5.0 \
    && test -x /verifier/bog-v8.0.0 && test -x /verifier/bog-v8.1.0 \
    && test -x /verifier/bog-v8.2.0 && test -x /verifier/bog-83-tail \
    && test -x /verifier/sqlite3-7.5 && command -v stdbuf && command -v findmnt \
    && /verifier/7.3-bin/rg --version | grep -q '^ripgrep 14[.]1[.]1' \
    && /verifier/7.3-bin/zstd --version | grep -q 'v1[.]5[.]7' \
    && command -v victoria-logs-1.55.0 && command -v rg \
    && test "$(sqlite3 -batch -bail :memory: 'CREATE VIRTUAL TABLE probe USING fts5(line); SELECT sqlite_version();')" = 3.40.1 \
    && python3 -c 'import sqlite3; assert sqlite3.sqlite_version == "3.40.1"; sqlite3.connect(":memory:").execute("CREATE VIRTUAL TABLE probe USING fts5(line)")' \
    && test -r /verifier/corpus/bog-blackbox/fixture.json.gz \
    && test -r /verifier/corpus/loghub-6.0.ndjson \
    && test -r /verifier/corpus/loghub-6.1-level19.zst && test -r /verifier/corpus/loghub-6.1-level3.zst \
    && test -r /verifier/corpus/loghub-6.2/SSH.log && test -r /verifier/corpus/loghub-6.2/Apache.log \
    && test -r /verifier/corpus/loghub-6.2/Linux.log && test -r /verifier/corpus/loghub-6.2/HDFS.log \
    && journalctl --version && systemd-journal-remote --version \
    && test "$(go env GOOS)" = linux \
    && go version | grep -Eq '^go version go1[.]27([.]| )'
USER 65532:65532
ENV HOME=/tmp GOCACHE=/verifier/gocache GOMODCACHE=/tmp/gomodcache
# Run the frozen preflight against the final corpus before this image can be pinned.
RUN python3 -B -c 'import sys; from pathlib import Path; sys.path.insert(0, "/verifier/journeys/8.1"); from o1_j1 import comparators; comparators(Path("/verifier/7.3-bin/zstd"), Path("/verifier/corpus"))'
RUN cd /fixtures && sha256sum -c mixed-loghub.ndjson.sha256
ENTRYPOINT ["/verifier/verify.sh"]

FROM bog-blackbox AS slipway
