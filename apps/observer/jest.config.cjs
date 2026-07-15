/** @type {import('jest').Config} */
module.exports = {
    testEnvironment: 'node',
    roots: ['<rootDir>/test'],
    testMatch: ['**/*.test.ts'],
    extensionsToTreatAsEsm: ['.ts'],
    moduleFileExtensions: ['ts', 'js', 'json'],
    transform: {
        '^.+\\.ts$': ['ts-jest', { useESM: true, tsconfig: '<rootDir>/tsconfig.json' }],
    },
    // Source uses NodeNext `.ts` (and emitted `.js`) relative import extensions.
    // Strip them so jest's resolver finds the matching `.ts` source file.
    moduleNameMapper: {
        '^@vhs-plus/domain$': '<rootDir>/../../packages/domain/src/index.ts',
        '^@vhs-plus/facts$': '<rootDir>/../../packages/facts/src/index.ts',
        '^@vhs-plus/postgres$': '<rootDir>/../../packages/postgres/src/index.ts',
        '^@vhs-plus/xrpl$': '<rootDir>/../../packages/xrpl/src/index.ts',
        '^(\\.{1,2}/.*)\\.(ts|js)$': '$1',
    },
};
