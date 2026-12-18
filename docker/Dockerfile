# one image holds all three programs, each container runs a different one
# build from the repo root: docker build -f docker/Dockerfile -t osn-cluster .
FROM fedora:41

# gcc and make to build, procps and iproute for ps and ip when poking around inside a container
RUN dnf install -y gcc make procps-ng iproute && dnf clean all

WORKDIR /cluster
COPY . .
# a fresh build inside the image, host binaries are excluded by .dockerignore so a stale one is never reused
RUN make -f scheduler.mk && make -f worker.mk && make -f client.mk
RUN if [ -d sample_test ]; then make -C sample_test; fi

# test jobs live at the same path in every container, because the scheduler reads the submitted file from its own disk
COPY docker/jobs/ /jobs/
RUN cc -O0 -o /jobs/segv /jobs/segv.c && cc -O0 -o /jobs/fpe /jobs/fpe.c && \
    cc -O2 -o /jobs/memhog /jobs/memhog.c && chmod +x /jobs/*.sh
