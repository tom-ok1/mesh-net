# A bare Ubuntu device for deploy/test/e2e.sh: systemd as PID 1, sshd, sudo and
# python3. The user admin logs in with the key given at build time and runs sudo
# without a password; the user app is an application's. No meshd.
FROM ubuntu:24.04

ENV container=docker
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        systemd systemd-sysv dbus openssh-server sudo python3 python3-venv \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && rm -f /lib/systemd/system/getty.target /lib/systemd/system/systemd*udev*

ARG AUTHORIZED_KEY
RUN test -n "$AUTHORIZED_KEY" \
    && useradd --create-home --shell /bin/bash admin \
    && usermod --password '*' admin \
    && printf 'admin ALL=(ALL) NOPASSWD:ALL\n' > /etc/sudoers.d/admin \
    && chmod 0440 /etc/sudoers.d/admin \
    && install -d -m 0700 -o admin -g admin /home/admin/.ssh \
    && printf '%s\n' "$AUTHORIZED_KEY" > /home/admin/.ssh/authorized_keys \
    && chown admin:admin /home/admin/.ssh/authorized_keys \
    && chmod 0600 /home/admin/.ssh/authorized_keys \
    && useradd --create-home --shell /bin/bash app

STOPSIGNAL SIGRTMIN+3
CMD ["/lib/systemd/systemd"]
