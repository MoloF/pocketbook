# The images of the kind stand, built from this repository. `make
# infra-images` builds every one of them and loads it into the cluster:
#
#   service    a Go service, the one of --build-arg SERVICE=<cmd/ directory>
#   site       the server of the site of the brands
#   web-proxy  nginx with the build of the back-office and the upstreams of
#              the kind stand
#
# The base images are named by digest: a tag can be moved to another image.
# Go is the version of go.mod, Node the one of web/.nvmrc and nginx the one
# of the compose stand.
ARG GO_IMAGE=golang:1.27.5-trixie@sha256:261318a21dda88645cf53c3b637541e430b830b17fe6254b4efad80d352934d2
ARG NODE_IMAGE=node:26.15.0-trixie-slim@sha256:d1bc497dd8ceb2b022365a924f667bca16d1cfe64079911ede70f426a8346818
ARG NGINX_IMAGE=nginx:1.30.9-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce
ARG DISTROLESS_IMAGE=gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

# ------------------------------------------------------------------- Go ---

# The code of the contracts and of the SQL queries is not in the repository:
# the Makefile writes it, with the generators at the versions it pins, as it
# does before every build on a machine.
FROM ${GO_IMAGE} AS go-build
WORKDIR /src
COPY Makefile .env.example ./
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    make gen-tools
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
# The tag of the images, which the services label their profiles with
# (pkg/obs): the build has no history of the repository to read it from.
ARG VERSION=unknown
# Static binaries: the image they run in has no C library.
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    make gen-ready && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-X github.com/MoloF/pocketbook/pkg/obs.version=${VERSION}" -o /out/ ./cmd/...

# The binary SERVICE names, or the build stops here: the image below has no
# shell to say that a name is wrong.
FROM go-build AS service-binary
ARG SERVICE
RUN test -n "$SERVICE" && test -x "/out/$SERVICE" || { echo "SERVICE: no service $SERVICE under cmd/"; exit 1; }; \
    cp "/out/$SERVICE" /service

# The user of the image is nonroot, 65532; the service needs nothing but its
# binary and its environment.
FROM ${DISTROLESS_IMAGE} AS service
COPY --from=service-binary /service /service
ENTRYPOINT ["/service"]

# ------------------------------------------------------------------ web ---

# The manifests of the workspace and the pnpm of its packageManager field.
# pnpm checks the lockfile against every package of the workspace, the
# end-to-end tests too.
FROM ${NODE_IMAGE} AS web-manifests
WORKDIR /src/web
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
COPY web/ui/package.json ui/
COPY web/site/package.json site/
COPY web/backoffice/package.json backoffice/
COPY web/e2e/package.json e2e/
RUN npm install --global "$(node --print 'require("./package.json").packageManager')"

FROM web-manifests AS web-build
RUN pnpm install --frozen-lockfile --filter '@pocketbook/site...' --filter '@pocketbook/backoffice...'
COPY web/ ./
RUN pnpm --dir site run build && pnpm --dir backoffice run build

# What the server of the site needs to run: the packages of its
# dependencies, without the tools that built it.
FROM web-manifests AS site-deps
RUN pnpm install --frozen-lockfile --prod --filter '@pocketbook/site...'

# The server of the site, started with the command of `pnpm start` of
# web/site: Node itself is the process, not a package manager in front of
# it, so SIGTERM reaches the server and it stops as it should. Node runs the
# TypeScript of server/ as it is, with the modules of app/ and of the ui
# package it imports, and the pages come from the build.
FROM ${NODE_IMAGE} AS site
# React and React Router run their production builds: the development ones
# check and warn on every render and are several times slower.
ENV NODE_ENV=production
WORKDIR /srv/web
COPY --from=site-deps /src/web/node_modules node_modules
COPY --from=site-deps /src/web/ui ui
COPY --from=site-deps /src/web/site site
COPY web/ui ui
COPY web/site site
COPY --from=web-build /src/web/site/build site/build
# The user node of the image, by its number: a pod that must not run as root
# can tell only a number from root.
USER 1000:1000
WORKDIR /srv/web/site
ENTRYPOINT ["node", "--max-old-space-size=256", "server/main.ts"]

# The proxy of the compose stand, with its nginx.conf, and with what compose
# mounts baked in: the build of the back-office, where nginx.conf serves it
# from, and the upstreams, which in kind are the Services of the services.
FROM ${NGINX_IMAGE} AS web-proxy
COPY deploy/compose/web-proxy/nginx.conf /etc/nginx/nginx.conf
COPY deploy/kind/web-proxy/upstreams.conf /etc/nginx/upstreams.conf
COPY --from=web-build /src/web/backoffice/build/client /srv/backoffice/build/client
# The user nginx of the image, by its number. Its port is above 1024 and its
# pid in /tmp; it writes its temporary files where the image keeps them.
RUN chown -R 101:101 /var/cache/nginx
USER 101:101
