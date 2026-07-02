/**
 * Captured payloads from a real public XRPL node (wss://xrplcluster.com, captured 2026-07-01), per
 * the rule that stream fixtures must not be hand-typed. They pin real wire shapes, notably that
 * `validationReceived.ledger_index` is a decimal string while `ledgerClosed.ledger_index` is a
 * number, and that `master_key` is absent on some validations.
 *
 * Exception: `manifestReceived` is rare on mainnet and none arrived during capture. The manifest
 * fixtures below are documented-shape fixtures (rippled manifests stream), marked as such, reusing
 * validator keys taken from the captured validations.
 */

export const subscribeSuccessResponse = {
    id: 1,
    result: {
        fee_base: 10,
        ledger_hash: '1785E7BABAEDF76B17337D97B6EA4E1D3121C31E9BE71C098EC306EF41BB1DFE',
        ledger_index: 105308230,
        ledger_time: 836253970,
        network_id: 0,
        reserve_base: 1000000,
        reserve_inc: 200000,
        validated_ledgers: '32570-105308230',
    },
    status: 'success',
    type: 'response',
} as const;

export const fullValidation = {
    cookie: '1300921187252457562',
    data: '2280000001260646E0442931D839133A120DCCED5EF6505A512FCCC91FB2D10501CD2571EBE745F8F5756E09F69CDB0B0DB00A65AA8445AD0F50170DCE83E03548BA007A3FE56C13F962057419C7FD46E90B12238DB2648125498D50195F4B1223959CE5A28FB46D1A70472EBC77CB23AF063C3C969038FD17CF2FC9E1732103E2DFECF8E66C3C9B67773151110290FE1681DE4930FBA4E747F3E0EE2DE869D376473045022100FCEEDDCE2D121271187F7F003422D6CD32AD55458FD88057AB9B7B573DBB487802205CCD9B646B6B1D4220B25B747A8F8FC21BCE349D02BCD014D5DBDE13A13990CE',
    flags: 2147483649,
    full: true,
    ledger_hash: '2FCCC91FB2D10501CD2571EBE745F8F5756E09F69CDB0B0DB00A65AA8445AD0F',
    ledger_index: '105308228',
    master_key: 'nHDaW3sopBasd3CDwLEm1D4NaKQbD7eHEuMxznCY9zp1WeC6U1N2',
    network_id: 0,
    signature:
        '3045022100FCEEDDCE2D121271187F7F003422D6CD32AD55458FD88057AB9B7B573DBB487802205CCD9B646B6B1D4220B25B747A8F8FC21BCE349D02BCD014D5DBDE13A13990CE',
    signing_time: 836253971,
    type: 'validationReceived',
    validated_hash: '5F4B1223959CE5A28FB46D1A70472EBC77CB23AF063C3C969038FD17CF2FC9E1',
    validation_public_key: 'n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT',
} as const;

export const partialValidation = {
    cookie: '0',
    data: '2280000000260646E0472931D8391451D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E73210225BBFD07C6083A30470140ED89D850E145FA93517E9002B2EA254E1A8AAE679976473045022100CC3B0CDF313EF3D07972CF1925F8381B60F1BE2AF694AB0B779ECDF17EF23ACF0220602DBBDCA9CEF77DFB037F8501555C8E15CF92A535B6B53CC97F100408CF717D',
    flags: 2147483648,
    full: false,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: '105308231',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    network_id: 0,
    signature:
        '3045022100CC3B0CDF313EF3D07972CF1925F8381B60F1BE2AF694AB0B779ECDF17EF23ACF0220602DBBDCA9CEF77DFB037F8501555C8E15CF92A535B6B53CC97F100408CF717D',
    signing_time: 836253972,
    type: 'validationReceived',
    validation_public_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
} as const;

export const noMasterKeyValidation = {
    cookie: '10429726670744520228',
    data: '2280000001260646E0462931D839123A90BDD525E2250624511785E7BABAEDF76B17337D97B6EA4E1D3121C31E9BE71C098EC306EF41BB1DFE5017538652205BCF3473C10D1552B52903495F8DEB88978D65FA205FCA6CE7D0B3675019EBDED62BF5EBFC316F29B21EF6398E9382A94E9304746BE3A8F4A38C21054FC7732103CADE31B71924E2717F6317BFB5BEDBE1921D3DA29C43C67B82F6F5108B51E8517647304502210096757B29A2E99C64339B268223E3C506F3363E06AD7795FF51BF5C20F63DF29B02201DCF2AA9991362DDDD16BFCE019BC1E8A99AEB571E93AE1865D3768D44AB0A4E',
    flags: 2147483649,
    full: true,
    ledger_hash: '1785E7BABAEDF76B17337D97B6EA4E1D3121C31E9BE71C098EC306EF41BB1DFE',
    ledger_index: '105308230',
    network_id: 0,
    signature:
        '304502210096757B29A2E99C64339B268223E3C506F3363E06AD7795FF51BF5C20F63DF29B02201DCF2AA9991362DDDD16BFCE019BC1E8A99AEB571E93AE1865D3768D44AB0A4E',
    signing_time: 836253970,
    type: 'validationReceived',
    validated_hash: 'EBDED62BF5EBFC316F29B21EF6398E9382A94E9304746BE3A8F4A38C21054FC7',
    validation_public_key: 'n94pbswt1hrJvrPmvYD6iuqRYq9aKk4Pv6BFXkAfmNbkc2eswdXh',
} as const;

export const ledgerClosed = {
    fee_base: 10,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: 105308231,
    ledger_time: 836253971,
    network_id: 0,
    reserve_base: 1000000,
    reserve_inc: 200000,
    txn_count: 31,
    type: 'ledgerClosed',
    validated_ledgers: '32570-105308231',
} as const;

// Documented-shape fixture (no capture available): a regular manifest broadcast.
export const documentedShapeManifest = {
    type: 'manifestReceived',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    domain: 'example.com',
    signature: '0123456789ABCDEF',
} as const;

// Documented-shape fixture (revocations are rare by design): seq 0xFFFFFFFF, no signing key.
export const documentedShapeRevocationManifest = {
    type: 'manifestReceived',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 4294967295,
    signature: '0123456789ABCDEF',
} as const;
