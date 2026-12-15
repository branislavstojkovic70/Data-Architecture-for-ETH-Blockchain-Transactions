# Native multi-arch Hadoop image. The official apache/hadoop image is amd64-only,
# so on Apple Silicon it would run under emulation.
FROM eclipse-temurin:17-jre-noble

ARG HADOOP_VERSION=3.5.0
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ARCH="$(dpkg --print-architecture)" \
 && SUFFIX="$([ "$ARCH" = arm64 ] && echo -aarch64 || true)" \
 && FILE="hadoop-${HADOOP_VERSION}${SUFFIX}.tar.gz" \
 && BASE="https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}" \
 && curl -fsSL -o /tmp/hadoop.tgz "$BASE/$FILE" \
 && echo "$(curl -fsSL "$BASE/$FILE.sha512" | awk '{print $NF}')  /tmp/hadoop.tgz" | sha512sum -c - \
 && tar -xzf /tmp/hadoop.tgz -C /opt \
 && mv "/opt/hadoop-${HADOOP_VERSION}" "$HADOOP_HOME" \
 && rm -rf /tmp/hadoop.tgz "$HADOOP_HOME/share/doc" \
 && groupadd --system --gid 1001 hadoop \
 && useradd --system --uid 1001 --gid hadoop --home /hadoop hadoop \
 && mkdir -p /hadoop/dfs/name /hadoop/dfs/data "$HADOOP_HOME/logs" \
 && chown -R hadoop:hadoop /hadoop "$HADOOP_HOME/logs"

COPY conf/core-site.xml conf/hdfs-site.xml $HADOOP_CONF_DIR/
COPY entrypoint.sh /usr/local/bin/entrypoint.sh

USER hadoop
WORKDIR /hadoop
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
