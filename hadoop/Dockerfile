FROM eclipse-temurin:11-jre-jammy
ARG TARGETARCH
RUN set -e; \
    suffix=''; if [ "$TARGETARCH" = arm64 ]; then suffix='-aarch64'; fi; \
    version=3.4.3; \
    name="hadoop-$version$suffix.tar.gz"; \
    curl -fsSL --retry 2 "https://downloads.apache.org/hadoop/common/hadoop-$version/$name" -o /tmp/hadoop.tar.gz; \
    mkdir /opt/hadoop; \
    tar -xzf /tmp/hadoop.tar.gz -C /opt/hadoop --strip-components=1 --wildcards \
        "hadoop-$version/bin" "hadoop-$version/libexec" "hadoop-$version/etc" \
        "hadoop-$version/share/hadoop/common" "hadoop-$version/share/hadoop/hdfs"; \
    rm /tmp/hadoop.tar.gz
ENV HADOOP_HOME=/opt/hadoop PATH="/opt/hadoop/bin:${PATH}"
RUN mkdir -p /opt/hadoop/share/hadoop/yarn /opt/hadoop/share/hadoop/mapreduce
