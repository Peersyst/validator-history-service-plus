ARG BASE_IMAGE=base
FROM ${BASE_IMAGE} AS integration

FROM integration AS release
ENV NODE_ENV=production
USER node
CMD [ "node", "/project/docker/migration-entrypoint.mjs" ]
