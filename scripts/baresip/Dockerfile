# baresip 软电话测试镜像
#
# 基于项目同一个 FreeSWITCH 镜像加装 baresip，便于：
#   - 与 FreeSWITCH 共享网络命名空间（SIP/RTP 全走 127.0.0.1，无需改 FS 的对外地址）
#   - 与 aether 测试进程同处一个容器，通过 ctrl_tcp 驱动接听/挂断
#
# 构建：docker build -t aether-baresip:1 -f scripts/baresip/Dockerfile .
FROM freeswitch-custom:v1.11.1

USER root

# baresip-core 含 core + 模块（含 ctrl_tcp）；baresip-ffmpeg 提供 wav 等编解码，
# 用于让软电话能真正处理媒体而不依赖声卡。
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      baresip-core \
      baresip-ffmpeg \
      procps \
 && rm -rf /var/lib/apt/lists/*

# 以 root 运行即可（测试容器，不承载业务）
WORKDIR /opt/aether

COPY scripts/baresip/entrypoint.sh /opt/aether/entrypoint.sh
COPY scripts/baresip/lab.sh /opt/aether/lab.sh
RUN chmod +x /opt/aether/entrypoint.sh /opt/aether/lab.sh

ENTRYPOINT ["/opt/aether/entrypoint.sh"]
