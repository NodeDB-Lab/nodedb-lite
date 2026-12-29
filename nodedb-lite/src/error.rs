//! Error types for NodeDB-Lite.

mod from_crdt;
mod from_crs;
mod from_engines;
#[cfg(feature = "sql")]
mod from_sql;
mod to_wire;
mod txn;

pub use txn::TxnError;

/// Errors specific to the Lite embedded engine.
#[derive(Debug, thiserror::Error)]
pub enum LiteError {
    #[error("storage error: {detail}")]
    Storage { detail: String },

    #[error("storage backend returned poison lock")]
    LockPoisoned,

    #[error("async task join failed: {detail}")]
    JoinError { detail: String },

    #[error("serialization error: {detail}")]
    Serialization { detail: String },

    #[error("namespace {ns} not recognized")]
    InvalidNamespace { ns: u8 },

    /// An operation or existing store requires an optional engine or SQL
    /// feature that this build compiled out. Maps to SQLSTATE `0A000`.
    #[error("engine '{engine}' requires cargo feature '{feature}' (not enabled in this build)")]
    EngineNotCompiled {
        engine: &'static str,
        feature: &'static str,
    },

    #[error("bad request: {detail}")]
    BadRequest { detail: String },

    /// A statement named a collection the engine it addressed does not
    /// hold. Maps to `collection_not_found` at the public API boundary.
    #[error("{engine} collection '{collection}' does not exist")]
    CollectionNotFound {
        engine: &'static str,
        collection: String,
    },

    /// A write that would duplicate a declared unique key. Maps to SQLSTATE
    /// `23505` at the SQL boundary.
    #[error("duplicate key value violates unique constraint on '{collection}': {detail}")]
    UniqueViolation { collection: String, detail: String },

    /// A write that would store NULL in a NOT NULL column. Maps to SQLSTATE
    /// `23502` at the SQL boundary.
    #[error("null value in column '{column}' of '{collection}' violates not-null constraint")]
    NotNullViolation { collection: String, column: String },

    /// A write violated a collection's typeguard constraint. Maps to SQLSTATE
    /// `23608` at the SQL boundary.
    #[error("type guard violation on '{collection}': {detail}")]
    TypeGuardViolation { collection: String, detail: String },

    #[error("sync error: {detail}")]
    Sync { detail: String },

    /// A message from Origin failed a sync frame header check. The sync
    /// session closes with it.
    #[error("sync frame from Origin did not decode: {0}")]
    SyncFrame(#[from] nodedb_types::sync::wire::FrameDecodeError),

    /// A sync frame body from Origin did not decode as its message type.
    #[error("sync {msg_type:?} body from Origin did not decode: {source}")]
    SyncBody {
        msg_type: nodedb_types::sync::wire::SyncMessageType,
        #[source]
        source: zerompk::Error,
    },

    #[error("query error: {0}")]
    Query(String),

    /// A clause names a column it cannot take, such as a position outside
    /// the SELECT list or a column outside GROUP BY. Origin renders it as
    /// SQLSTATE `42P10` or `42803`. Maps to `BAD_REQUEST`, as on Origin.
    #[error("{detail}")]
    InvalidReference { detail: String },

    /// A clause names a FROM-clause entry outside its scope, such as an ON
    /// inside a comma item that reads another item. SQLSTATE `42P01`.
    #[error("invalid reference to FROM-clause entry for table \"{table}\"")]
    InvalidFromReference { table: String },

    /// A statement names a column no relation in its scope has. SQLSTATE
    /// `42703`.
    #[error("column \"{column}\" does not exist")]
    UndefinedColumn { column: String },

    /// A comparison of two typed operands whose types have no operator
    /// between them, such as `integer = boolean`. SQLSTATE `42883`, the
    /// class Origin gives the same planner error.
    #[error("{detail}")]
    UndefinedOperator { detail: String },

    #[error("Arrow type conversion: expected {expected}, got {got}")]
    ArrowTypeConversion { expected: String, got: String },

    #[error("backpressure: {detail}")]
    Backpressure { detail: String },

    /// Feature or SQL construct not supported in this Lite beta release.
    #[error("unsupported: {detail}")]
    Unsupported { detail: String },

    /// A DDL operation attempted to create or add an object that already
    /// exists. Maps to `ALREADY_EXISTS`, SQLSTATE `42P07`.
    #[error("{detail}")]
    AlreadyExists { detail: String },

    /// An invariant violation or missing internal metadata prevented completing
    /// the request. Maps to `INTERNAL`, SQLSTATE `XX000`.
    #[error("internal error: {detail}")]
    Internal { detail: String },

    /// The OPFS worker bridge failed to start or encountered an IPC error.
    ///
    /// This variant is produced when `PagedbStorage::open_opfs` cannot spawn
    /// the dedicated Web Worker or when the worker signals a corruption-class
    /// failure that cannot be recovered automatically (OPFS has no rename).
    #[error("OPFS worker bridge failed: {detail}")]
    WorkerFailed { detail: String },

    /// An error during key derivation, salt I/O, or encryption setup.
    #[error("encryption error: {detail}")]
    Encryption { detail: String },

    /// A corruption-class failure surfaced from the storage backend.
    ///
    /// Kept as a distinct variant (rather than folded into [`LiteError::Storage`])
    /// so the corruption signal survives the error-type conversions and reaches
    /// the open-sequence recovery driver, which renames the corrupt store aside,
    /// recreates a fresh one, and retries the open exactly once.
    #[error("storage corrupted: {detail}")]
    Corrupted { detail: String },

    /// A full-text index update failed while writing a document.
    ///
    /// The write that triggered it must fail too: the row and its postings are
    /// written together, and nothing re-indexes the gap afterwards — the next
    /// write to the document only indexes its new text, so a swallowed failure
    /// leaves the document permanently missing from (or stale in) the index.
    #[error("full-text index update failed for {collection}: {detail}")]
    FtsIndex { collection: String, detail: String },

    /// A full-text read named a field no document of the collection holds as
    /// text, while other fields of the collection are text-indexed. Maps to a
    /// bad-request error at the public API boundary.
    #[error(
        "collection '{collection}' has no full-text index for field '{field}': \
         write a document with a string value in '{field}', or search with an \
         empty field to cover every string field"
    )]
    TextIndexMissing { collection: String, field: String },

    /// A full-text query the index cannot run, such as a query with only
    /// negated terms. Maps to a bad-request error at the public API boundary.
    #[error("invalid full-text query on {collection}: {detail}")]
    FtsQueryInvalid { collection: String, detail: String },

    /// A full-text index read failed. The search fails with it: an empty
    /// result would claim that no document matches.
    #[error("full-text search failed for {collection}: {detail}")]
    FtsSearch { collection: String, detail: String },

    /// A KV counter atomic read a stored value it cannot parse as a number,
    /// or computed a result out of range. Maps to SQLSTATE `22P02` or `22003`
    /// at the SQL boundary, the same as Origin.
    #[cfg(feature = "sql")]
    #[error("{fault} on {collection}")]
    CounterFault {
        collection: String,
        fault: nodedb_physical::kv_atomic::CounterFault,
    },

    /// A value of the wrong kind for its target: a KV atomic on a typed row
    /// with no column of the type it reads, a text element in a `VECTOR`
    /// literal, a scalar write onto a nested CRDT container. `collection` is
    /// empty when the fault names no collection. SQLSTATE `42804`.
    #[error("{}", type_mismatch_message(.collection, .detail))]
    TypeMismatch { collection: String, detail: String },

    /// A clause takes a value of a type it cannot use, such as a WHERE whose
    /// value is no boolean. SQLSTATE `42804`, the public class Origin gives
    /// the same planner error.
    #[error("{detail}")]
    DatatypeMismatch { detail: String },

    /// An input the engine cannot compute on: a vector of the wrong
    /// dimension, or index input it cannot use. The same public error
    /// Origin raises for the same fault, SQLSTATE `22000`.
    #[error("{detail}")]
    DataException { detail: String },

    /// A geometry in an SRID other than the SRID of the spatial index it
    /// writes to or queries. The first entry fixes the index SRID. No
    /// implicit transform runs. SQLSTATE `22000`, as on Origin.
    #[error(
        "spatial index on {collection}.{field} is SRID {index_srid}; geometry is SRID {row_srid}"
    )]
    MixedSrid {
        collection: String,
        field: String,
        index_srid: u32,
        row_srid: u32,
    },

    /// A value past the range of its numeric type: an integer wider than
    /// its column, a constant that overflows. SQLSTATE `22003`.
    #[error("{detail}")]
    NumericValueOutOfRange { detail: String },

    /// Division or modulo by a zero divisor. SQLSTATE `22012`.
    #[error("division by zero")]
    DivisionByZero,

    /// `ln` or `log` of zero or a negative number. SQLSTATE `2201E`.
    #[error("{detail}")]
    InvalidArgumentForLogarithm { detail: String },

    /// `sqrt` of a negative number, or `power` outside its domain.
    /// SQLSTATE `2201F`.
    #[error("{detail}")]
    InvalidArgumentForPowerFunction { detail: String },

    /// Text that spells no value of its target type, such as `'x'::uuid`.
    /// SQLSTATE `22P02`.
    #[error("{detail}")]
    InvalidTextRepresentation { detail: String },

    /// Text that spells no value of a date or time type. SQLSTATE `22007`.
    #[error("{detail}")]
    InvalidDatetimeFormat { detail: String },

    /// A request needs more than a fixed engine budget allows, such as an
    /// exact median over more distinct values than its budget holds.
    /// SQLSTATE `54000`.
    #[error("{detail}")]
    ProgramLimitExceeded { detail: String },

    /// A scalar subquery used as an expression returned more than one row.
    /// SQLSTATE `21000`.
    #[error("{detail}")]
    CardinalityViolation { detail: String },

    /// A statement or CRDT operation named an object that does not exist,
    /// such as a document absent at the requested version. SQLSTATE `42704`.
    #[error("{object} does not exist")]
    UndefinedObject { object: String },

    /// The user-defined CRS set refused a change. A code outside the user
    /// range is a data exception. A live or dropped code already exists. A
    /// drop of a code that is not live names an undefined object.
    #[error(transparent)]
    CustomCrs(#[from] nodedb_crs::CustomCrsError),

    /// A drop refused while other definitions name `object`. `detail` names
    /// every dependent. SQLSTATE `2BP01`.
    #[error("{detail}")]
    DependentObjectsExist { object: String, detail: String },

    /// The object exists, but not in the state the request needs, such as a
    /// CRDT version below the compaction boundary. SQLSTATE `55000`.
    #[error("{detail}")]
    ObjectNotReady { object: String, detail: String },

    /// A named constraint refused a write. `constraint` names the
    /// constraint. SQLSTATE class `23`.
    #[error("constraint violation: {constraint} on '{collection}': {detail}")]
    ConstraintViolation {
        collection: String,
        constraint: String,
        detail: String,
    },

    /// The request applied nothing it reports as done. The same request
    /// succeeds once a transient condition clears: missing causal history
    /// arrives, or a full queue drains. Retriable.
    #[error("refused, retry: {detail}")]
    RetryableRefusal { detail: String },

    /// The caller is not allowed to perform the request: expired auth or a
    /// delta signature that does not check out.
    #[error("authorization denied on {resource}")]
    AuthorizationDenied { resource: String },

    /// A caller named a collection that holds Lite's internal state: its
    /// name starts with `__`. Nothing was read or changed. Maps to
    /// `AUTHORIZATION_DENIED`, SQLSTATE `42501`, as Origin refuses its
    /// internal catalog.
    #[error(
        "collection '{collection}' is reserved: names starting with '__' hold internal \
         state and no caller reads or writes them; use a name without the '__' prefix"
    )]
    ReservedCollection { collection: String },

    /// A pre-validation gate refused the request, such as a replayed sync
    /// sequence number. The same request fails the same way every time.
    #[error("pre-validation rejected: {reason}")]
    PrevalidationRejected { reason: String },

    /// The state of a transaction block refused the statement.
    /// [`TxnError::sqlstate`] names its SQLSTATE.
    #[error(transparent)]
    Transaction(#[from] TxnError),

    /// An open that must find a store found none. It created nothing.
    /// Maps to `DATABASE_NOT_FOUND`.
    #[error(
        "no database exists at {path}: open it with OpenMode::Create to create one, \
         or check the path"
    )]
    StoreNotFound { path: String },

    /// A write on a database opened read-only. Nothing changed. Maps to
    /// `MIRROR_READ_ONLY`, SQLSTATE `25006`.
    #[error("{operation} refused: the database is open read-only; reopen it writable to change it")]
    ReadOnly { operation: String },

    /// A read-only open needs a step that writes the store. The open fails
    /// and writes nothing. Maps to `OBJECT_NOT_READY`, SQLSTATE `55000`.
    #[error(
        "the store needs a writable open before a read-only open: {detail}; open it writable \
         once, then retry the read-only open"
    )]
    WritableOpenRequired { detail: String },

    /// An open snapshot observed a structural change (DDL, compaction, index
    /// rebuild, or drop) on `collection` since capture. Maps to `WRITE_CONFLICT`
    /// (`40001`).
    #[error(
        "snapshot invalidated on collection '{collection}' by a structural change: \
         retry on a fresh snapshot"
    )]
    SnapshotInvalidated { collection: String },

    /// An open snapshot exceeded its retention or age limit and was expired.
    /// Maps to `WRITE_CONFLICT` (`40001`).
    #[error("snapshot expired: {reason}; open a fresh snapshot")]
    SnapshotExpired { reason: String },
}

/// `detail` alone when no collection is named.
fn type_mismatch_message(collection: &str, detail: &str) -> String {
    if collection.is_empty() {
        detail.to_string()
    } else {
        format!("type mismatch on {collection}: {detail}")
    }
}

impl LiteError {
    /// `collection` is not a collection of `engine` (`"strict"`,
    /// `"columnar"`).
    pub fn collection_not_found(engine: &'static str, collection: impl Into<String>) -> Self {
        Self::CollectionNotFound {
            engine,
            collection: collection.into(),
        }
    }

    /// `e` classified as `From<CrdtError>` classifies it. A storage-class
    /// error names `op`, the operation that raised it.
    pub(crate) fn crdt(op: &str, e: nodedb_crdt::CrdtError) -> Self {
        Self::from(e).within(op)
    }

    /// The class of an argument outside the domain of `sqrt`, a logarithm or
    /// `power`: `2201E` for a logarithm, `2201F` otherwise.
    pub(crate) fn math_domain(fault: nodedb_query::expr::MathDomain) -> Self {
        use nodedb_query::expr::MathDomainClass;
        let detail = fault.to_string();
        match fault.class() {
            MathDomainClass::Logarithm => Self::InvalidArgumentForLogarithm { detail },
            MathDomainClass::PowerFunction => Self::InvalidArgumentForPowerFunction { detail },
        }
    }

    /// `self` with `op` named in a storage-class detail. Every other class
    /// keeps its variant and message.
    pub(crate) fn within(self, op: &str) -> Self {
        match self {
            Self::Storage { detail } => Self::Storage {
                detail: format!("{op}: {detail}"),
            },
            other => other,
        }
    }
}

/// A vector engine error, classified as Origin classifies it: an input
/// vector of the wrong dimension, or index input the engine cannot use, is
/// the caller's data error; a memory budget refusal is backpressure; a
/// stored-data or checkpoint failure is corruption.
#[cfg(feature = "vector")]
impl From<nodedb_vector::error::VectorError> for LiteError {
    fn from(e: nodedb_vector::error::VectorError) -> Self {
        use nodedb_vector::error::VectorError as Ve;
        let detail = e.to_string();
        match e {
            Ve::DimensionMismatch { .. } | Ve::InvalidInput { .. } => {
                Self::DataException { detail }
            }
            Ve::BudgetExhausted(_) => Self::Backpressure { detail },
            Ve::SegmentIo(_) | Ve::InvalidFilterBitmap { .. } => Self::Storage { detail },
            // `VectorError` is `#[non_exhaustive]`; every other variant is a
            // stored-data or checkpoint failure.
            _ => Self::Corrupted { detail },
        }
    }
}

/// Returns `true` when `e` is the corruption-class variant that should drive
/// the store-recovery retry (rename the corrupt store, recreate fresh, reopen).
pub(crate) fn is_corruption(e: &LiteError) -> bool {
    matches!(e, LiteError::Corrupted { .. })
}

/// Expression evaluation failure. Division or modulo by a zero divisor is
/// [`LiteError::DivisionByZero`], SQLSTATE `22012`, as on Origin. A call
/// to a function no evaluator implements, or a function argument it cannot
/// compute on (vectors of different dimensions, an argument of the wrong
/// type, a malformed JSONPath), is [`LiteError::Query`]. SQL requires each
/// to fail the statement rather than fold the row to `NULL`. An exact
/// aggregate total out of range is
/// [`LiteError::NumericValueOutOfRange`], the class Origin gives it. A CRS,
/// SRID, transform, geometry or argument-value fault is
/// [`LiteError::DataException`], SQLSTATE `22000`, as on Origin. A `CAST`
/// of text that spells no value keeps its own class, as on Origin.
impl From<nodedb_query::EvalError> for LiteError {
    fn from(e: nodedb_query::EvalError) -> Self {
        use nodedb_query::EvalError as Ee;
        match e {
            e @ (Ee::NumericOverflow { .. }
            | Ee::NumericFieldOverflow { .. }
            | Ee::OutOfRange(_)
            | Ee::NumericSpecialValue { .. }) => Self::NumericValueOutOfRange {
                detail: e.to_string(),
            },
            Ee::MathDomain(fault) => Self::math_domain(fault),
            e @ Ee::InvalidTextRepresentation { .. } => Self::InvalidTextRepresentation {
                detail: e.to_string(),
            },
            e @ Ee::InvalidDatetimeFormat { .. } => Self::InvalidDatetimeFormat {
                detail: e.to_string(),
            },
            Ee::DivisionByZero => Self::DivisionByZero,
            e @ (Ee::UnknownFunction { .. }
            | Ee::VectorDimensionMismatch { .. }
            | Ee::ArgumentType { .. }
            | Ee::InvalidJsonPath { .. }) => Self::Query(e.to_string()),
            e @ (Ee::Crs { .. }
            | Ee::MixedSrid { .. }
            | Ee::Transform { .. }
            | Ee::Geometry { .. }
            | Ee::ArgumentValue { .. }) => Self::DataException {
                detail: e.to_string(),
            },
        }
    }
}

/// A value that has no raw byte form, such as a geometry used as a KV key.
/// A bad-request error, as on Origin.
impl From<nodedb_types::NotScalar> for LiteError {
    fn from(e: nodedb_types::NotScalar) -> Self {
        Self::BadRequest {
            detail: e.to_string(),
        }
    }
}

/// A geometry names an SRID no CRS defines, or one a user dropped.
/// SQLSTATE `22000`, as on Origin.
impl From<nodedb_crs::UnknownSrid> for LiteError {
    fn from(e: nodedb_crs::UnknownSrid) -> Self {
        Self::DataException {
            detail: e.to_string(),
        }
    }
}

impl From<nodedb_types::columnar::SchemaError> for LiteError {
    fn from(e: nodedb_types::columnar::SchemaError) -> Self {
        Self::BadRequest {
            detail: e.to_string(),
        }
    }
}

#[cfg(test)]
#[path = "error/tests.rs"]
mod tests;
