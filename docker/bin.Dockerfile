ARG ARCH

FROM gcr.io/distroless/cc-debian13:nonroot-${ARCH} AS base

FROM busybox:1.38.0 AS cleaner
# small diversion through busybox to remove some files

COPY --from=base / /clean

RUN rm -r /clean/usr/lib/*-linux-gnu/libgomp*  \
       /clean/usr/lib/*-linux-gnu/libssl*  \
       /clean/usr/lib/*-linux-gnu/libstdc++* \
       /clean/usr/lib/*-linux-gnu/engines-3 \
       /clean/usr/lib/*-linux-gnu/libcrypto.so.3 \
       /clean/usr/lib/*-linux-gnu/gconv \
       /clean/var/lib/dpkg/status.d/libgomp1*  \
       /clean/var/lib/dpkg/status.d/libssl3*  \
       /clean/var/lib/dpkg/status.d/libstdc++6* \
       /clean/usr/share/doc/libssl3* \
       /clean/usr/share/doc/libstdc++6 \
       /clean/usr/share/doc/libgomp1

FROM scratch

ARG BIN
ARG EXPIRES=Never
LABEL maintainer="moderation@vakamo.com" quay.expires-after=${EXPIRES}

# everything is read-only, /tmp included: Lakekeeper writes no files at runtime
COPY --chmod=555 --from=cleaner /clean /

# copy the build artifact from the build stage
COPY --chmod=555 ${BIN} /home/nonroot/lakekeeper

# run as the nonroot user of the distroless base image
USER 65532:65532

# # set the startup command to run your binary
ENTRYPOINT ["/home/nonroot/lakekeeper"]
