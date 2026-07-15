ARG BASE_IMAGE=base
FROM ${BASE_IMAGE} AS integration
ARG TURBO_TEAM=peersyst
ENV TURBO_TEAM=$TURBO_TEAM

# Include observer
COPY apps/observer /project/apps/observer
# Install observer dependencies
RUN pnpm install

# Lint observer
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN \
    npx turbo run lint --filter=@vhs-plus/observer
# Check types observer
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN \
    npx turbo run check-types --filter=@vhs-plus/observer
# Test observer
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN \
    npx turbo run test --filter=@vhs-plus/observer
# Build observer
WORKDIR /project/apps/observer
RUN pnpm build

WORKDIR /project
# Isolate observer for production (requires injectWorkspacePackages in pnpm-workspace.yaml)
RUN --mount=type=secret,id=turbo_token,env=TURBO_TOKEN \
    pnpm --filter=@vhs-plus/observer deploy --prod /artifacts


FROM gcr.io/distroless/nodejs24-debian13:nonroot AS release
WORKDIR /app
COPY --from=integration /artifacts/dist /app/dist
COPY --from=integration /artifacts/node_modules /app/node_modules
COPY --from=integration /artifacts/package.json /app/package.json
COPY --from=integration /project/docker/runtime-entrypoint.mjs /app/runtime-entrypoint.mjs
ENV NODE_ENV=production
USER nonroot
CMD [ "runtime-entrypoint.mjs" ]
