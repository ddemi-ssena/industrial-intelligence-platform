// Create the platform's MongoDB collections, validators and indexes (ADR-0002, docs/mongodb.md).
// Idempotent: existing collections keep their data; validators are re-applied with collMod and
// indexes with createIndex. An existing collection with incompatible options stops the script
// with a non-zero exit instead of being changed. Runs in the one-shot `mongo-init` compose
// service: `mongosh --nodb --file`, credentials from the environment (never on the command line).
//
// MongoDB 8.0 rejects validators on time series collections (createCollection: "'timeseries' is
// not allowed with 'validator'"; collMod: "option not supported on a time-series collection").
// `sensor_readings` therefore has no database validator: its document shape is enforced by the
// processor's single write path (`iip_core.processing.reading_document`) and documented in
// docs/mongodb.md.

const env = process.env;
const required = ["MONGO_ROOT_USERNAME", "MONGO_ROOT_PASSWORD"];
for (const name of required) {
  if (!env[name]) {
    print(`error: ${name} is not set`);
    quit(1);
  }
}
const host = env.MONGO_HOST || "mongo";
const dbName = env.MONGO_DATABASE || "iip";
const uri =
  `mongodb://${encodeURIComponent(env.MONGO_ROOT_USERNAME)}:` +
  `${encodeURIComponent(env.MONGO_ROOT_PASSWORD)}@${host}:27017/admin`;
const target = connect(uri).getSiblingDB(dbName);

const INTEGER = ["int", "long"];
const STRICT = { validationLevel: "strict", validationAction: "error" };

const LEDGER_SCHEMA = {
  bsonType: "object",
  required: ["_id", "state", "owner", "token", "lease_until"],
  additionalProperties: false,
  properties: {
    _id: { bsonType: "string", pattern: "^mp3-[0-9a-f]{32}$" },
    state: { enum: ["CLAIMED", "PERSISTED", "DONE"] },
    owner: { bsonType: "string", minLength: 1 },
    token: { bsonType: INTEGER, minimum: 1 },
    lease_until: { bsonType: "date" },
    persisted_token: { bsonType: [...INTEGER, "null"] },
  },
};

const DQ_SCHEMA = {
  bsonType: "object",
  required: [
    "stage", "reason", "issues", "event_id", "machine_id", "timestamp", "dlq", "logged_at",
  ],
  additionalProperties: false,
  properties: {
    _id: { bsonType: "string", pattern: "^dq-[0-9a-f]{32}$" },
    stage: { enum: ["producer", "processor", "unknown"] },
    reason: { bsonType: "string" },
    issues: {
      bsonType: "array",
      items: {
        bsonType: "object",
        required: ["field", "code"],
        additionalProperties: false,
        properties: { field: { bsonType: "string" }, code: { bsonType: "string" } },
      },
    },
    event_id: { bsonType: ["string", "null"] },
    machine_id: { bsonType: ["string", "null"] },
    timestamp: { bsonType: ["date", "null"] },
    dlq: {
      bsonType: "object",
      required: ["partition", "offset"],
      additionalProperties: false,
      properties: { partition: { bsonType: "int" }, offset: { bsonType: INTEGER } },
    },
    record: { bsonType: "object" },
    record_text: { bsonType: "string" },
    logged_at: { bsonType: "date" },
  },
  oneOf: [
    { required: ["record"], not: { required: ["record_text"] } },
    { required: ["record_text"], not: { required: ["record"] } },
  ],
};

// `machine_events` holds one schema per event type (docs/mongodb.md); a record must match exactly
// one of them.
//
// Failure records loaded from data/reference/failure_intervals.csv by `iip-load-events`
// (iip_core.machine_events).
const FAILURE_EVENT_SCHEMA = {
  bsonType: "object",
  required: [
    "_id", "machine_id", "event_type", "timestamp", "start", "end", "failure_type", "severity",
    "source",
  ],
  additionalProperties: false,
  properties: {
    _id: { bsonType: "string", pattern: "^failure:.+:[1-9][0-9]*$" },
    machine_id: { bsonType: "string", minLength: 1 },
    event_type: { enum: ["failure"] },
    timestamp: { bsonType: "date" },
    start: { bsonType: "date" },
    end: { bsonType: "date" },
    failure_type: { bsonType: "string", pattern: "^[a-z0-9_]+$" },
    severity: { bsonType: "string", pattern: "^[a-z0-9_]+$" },
    source: {
      bsonType: "object",
      required: ["file", "row", "source_nr", "failure", "severity", "report"],
      additionalProperties: false,
      properties: {
        file: { bsonType: "string" },
        row: { bsonType: "int", minimum: 1 },
        source_nr: { bsonType: "string" },
        failure: { bsonType: "string" },
        severity: { bsonType: "string" },
        report: { bsonType: "string" },
      },
    },
  },
};

// Anomaly records written by the online scorer `iip-scorer` (iip_core.anomalies): one per
// flagged reading, identified by its `event_id`.
const ANALOG_SENSORS = [
  "TP2", "TP3", "H1", "DV_pressure", "Reservoirs", "Oil_temperature", "Motor_current",
];
const DIGITAL_SENSORS = [
  "COMP", "DV_eletric", "Towers", "MPG", "LPS", "Pressure_switch", "Oil_level",
  "Caudal_impulses",
];
const ANOMALY_EVENT_SCHEMA = {
  bsonType: "object",
  required: [
    "_id", "machine_id", "event_type", "timestamp", "event_id", "score", "model_name",
    "model_version", "sensor_data",
  ],
  additionalProperties: false,
  properties: {
    _id: { bsonType: "string", pattern: "^anomaly:mp3-[0-9a-f]{32}$" },
    machine_id: { bsonType: "string", minLength: 1 },
    event_type: { enum: ["anomaly"] },
    timestamp: { bsonType: "date" },
    event_id: { bsonType: "string", pattern: "^mp3-[0-9a-f]{32}$" },
    score: { bsonType: "double" },
    model_name: { bsonType: "string", minLength: 1 },
    model_version: { bsonType: "string", minLength: 1 },
    sensor_data: {
      bsonType: "object",
      required: [...ANALOG_SENSORS, ...DIGITAL_SENSORS],
      additionalProperties: false,
      properties: Object.fromEntries([
        ...ANALOG_SENSORS.map((name) => [name, { bsonType: "double" }]),
        ...DIGITAL_SENSORS.map((name) => [name, { bsonType: "int", enum: [0, 1] }]),
      ]),
    },
  },
};

const MACHINE_EVENTS_SCHEMA = { oneOf: [FAILURE_EVENT_SCHEMA, ANOMALY_EVENT_SCHEMA] };

const COLLECTIONS = [
  {
    name: "sensor_readings",
    timeseries: { timeField: "timestamp", metaField: "meta", granularity: "seconds" },
    schema: null, // see the header: enforced in code by iip_core.processing.reading_document
    indexes: [
      { key: { event_id: 1 }, name: "event_id_1" },
      { key: { "meta.machine_id": 1, timestamp: -1 }, name: "machine_time_desc" },
    ],
  },
  { name: "ingest_ledger", schema: LEDGER_SCHEMA, indexes: [] },
  {
    name: "data_quality_logs",
    schema: DQ_SCHEMA,
    indexes: [
      { key: { logged_at: -1 }, name: "logged_at_desc" },
      { key: { event_id: 1 }, name: "event_id_1" },
    ],
  },
  {
    name: "machine_events",
    schema: MACHINE_EVENTS_SCHEMA,
    indexes: [{ key: { machine_id: 1, timestamp: -1 }, name: "machine_time_desc" }],
  },
];

function fail(message) {
  print(`error: ${message}`);
  quit(1);
}

function ensure(spec) {
  const [info] = target.getCollectionInfos({ name: spec.name });
  const validator = spec.schema ? { $jsonSchema: spec.schema } : null;
  let action;
  if (!info) {
    const options = validator ? { validator, ...STRICT } : {};
    if (spec.timeseries) options.timeseries = spec.timeseries;
    target.createCollection(spec.name, options);
    action = "created";
  } else {
    const expectedType = spec.timeseries ? "timeseries" : "collection";
    if (info.type !== expectedType) {
      fail(`${dbName}.${spec.name} is a ${info.type}, expected a ${expectedType}`);
    }
    if (spec.timeseries) {
      const actual = info.options.timeseries || {};
      for (const key of ["timeField", "metaField", "granularity"]) {
        if (actual[key] !== spec.timeseries[key]) {
          fail(
            `${dbName}.${spec.name} has timeseries.${key}=${actual[key]}, ` +
              `expected ${spec.timeseries[key]}`,
          );
        }
      }
    }
    if (validator) {
      target.runCommand({ collMod: spec.name, validator, ...STRICT });
      action = "updated validator";
    } else {
      action = "exists";
    }
  }
  for (const index of spec.indexes) {
    target.getCollection(spec.name).createIndex(index.key, { name: index.name });
  }
  const names = target
    .getCollection(spec.name)
    .getIndexes()
    .map((i) => i.name)
    .sort();
  const validation = validator ? "validator on" : "no validator (enforced in code)";
  print(`${dbName}.${spec.name}: ${action}; ${validation}; indexes ${names.join(", ")}`);
}

for (const spec of COLLECTIONS) ensure(spec);
print(`mongo-init: ${COLLECTIONS.length} collections ready in ${dbName}`);
