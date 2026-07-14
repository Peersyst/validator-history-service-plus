# syntax=docker/dockerfile:1
FROM node:24.18.0 AS base
ARG PNPM_VERSION=11.8.0
ARG TURBO_TEAM=peersyst
ENV TURBO_TEAM=$TURBO_TEAM
WORKDIR /project
RUN npm install -g pnpm@${PNPM_VERSION}

# Install package and app dependencies from stable workspace metadata
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml turbo.json ./
COPY apps/observer/package.json apps/observer/package.json
COPY packages/domain/package.json packages/domain/package.json
COPY packages/facts/package.json packages/facts/package.json
COPY packages/postgres/package.json packages/postgres/package.json
COPY packages/tsconfig/package.json packages/tsconfig/package.json
COPY packages/xrpl/package.json packages/xrpl/package.json
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN pnpm install

# Add source after the dependency layer so code-only changes reuse it
COPY . /project
# Build dist packages
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run build --filter="./packages/**/*"
# Run linting
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run lint --filter="./packages/**/*"
# Run checking types
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run check-types --filter="./packages/**/*"
# Run testing. @vhs-plus/postgres tests use Testcontainers and need a Docker daemon,
# which is not available inside an image build, so they are excluded here.
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN npx turbo run test --filter="./packages/**/*" --filter="!@vhs-plus/postgres"
