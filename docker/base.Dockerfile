# syntax=docker/dockerfile:1
FROM node:24.18.0 AS base
ARG PNPM_VERSION=11.8.0
ARG TURBO_TEAM=peersyst
ENV TURBO_TEAM=$TURBO_TEAM
WORKDIR /project
RUN npm install -g pnpm@${PNPM_VERSION}

# Add project files
COPY . /project
# Install package and app dependencies
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN pnpm install
# Build dist packages
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run build --filter="./packages/**/*"
# Run linting
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run lint --filter="./packages/**/*"
# Run checking types
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run check-types --filter="./packages/**/*"
# Run testing. @vhs-plus/postgres tests use Testcontainers and need a Docker daemon,
# which is not available inside an image build, so they are excluded here.
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run test --filter="./packages/**/*" --filter="!@vhs-plus/postgres"
