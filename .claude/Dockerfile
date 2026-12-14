ARG PHP_VERSION=8.4

FROM ghcr.io/kuaukutsu/agent-skills:claude-php${PHP_VERSION} AS build

# Arguments
ARG UID=10001
ARG WORKDIR="/src"

# Add user
RUN <<EOF
    getent group developer || addgroup -g ${UID} developer
    if ! getent passwd ${UID} >/dev/null; then
      adduser -u ${UID} -G developer -s /bin/sh -D developer;
    else
      existing_user=$(getent passwd 1000 | cut -d: -f1) &&
      addgroup ${existing_user} developer;
    fi
EOF

FROM build AS agent

USER $UID
WORKDIR $WORKDIR

# herdr
RUN curl -fsSL https://releases.herdr.dev/app/install.sh | sh
ENV PATH="/home/developer/.local/bin:${PATH}"

RUN <<EOF
  git config --global user.name "Dmitriy Krivopalov"
  git config --global user.email "dimarik82@gmail.com"
EOF

ENTRYPOINT ["agent.sh"]
CMD ["bash", "-l"]