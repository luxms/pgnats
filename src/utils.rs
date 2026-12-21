use std::ffi::CStr;

use crate::bgw::pgrx_wrappers::dsm::DsmHandle;

use anyhow::Ok;
use pgrx::pg_sys as sys;

pub trait FromBytes: Sized {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self>;
}

impl FromBytes for Vec<u8> {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self> {
        Ok(bytes)
    }
}

impl FromBytes for serde_json::Value {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self> {
        let string = String::from_bytes(bytes)?;

        Ok(serde_json::from_str(&string)?)
    }
}

impl FromBytes for pgrx::Json {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self> {
        Ok(Self(serde_json::Value::from_bytes(bytes)?))
    }
}

impl FromBytes for pgrx::JsonB {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self> {
        Ok(Self(serde_json::Value::from_bytes(bytes)?))
    }
}

impl FromBytes for String {
    fn from_bytes(bytes: Vec<u8>) -> anyhow::Result<Self> {
        Ok(String::from_utf8(bytes)?)
    }
}

pub trait ToBytes: Sized {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>>;
}

impl ToBytes for Vec<u8> {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        Ok(self)
    }
}

impl ToBytes for serde_json::Value {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self)?)
    }
}

impl ToBytes for String {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        Ok(self.into_bytes())
    }
}

impl ToBytes for &str {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        Ok(self.as_bytes().to_vec())
    }
}

impl ToBytes for pgrx::Json {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        self.0.to_bytes()
    }
}

impl ToBytes for pgrx::JsonB {
    fn to_bytes(self) -> anyhow::Result<Vec<u8>> {
        self.0.to_bytes()
    }
}

pub(crate) fn extract_headers(v: serde_json::Value) -> async_nats::HeaderMap {
    let mut map = async_nats::HeaderMap::new();

    if let Some(obj) = v.as_object() {
        for (k, v) in obj {
            if let Some(v) = v.as_str() {
                map.append(k.as_str(), v);
            }
        }
    }

    map
}

pub fn pack_oid_dsmh_to_i64(oid: sys::Oid, dsmh: DsmHandle) -> i64 {
    ((oid.to_u32() as u64) << 32 | (*dsmh as u64)) as i64
}

pub fn unpack_i64_to_oid_dsmh(value: i64) -> (sys::Oid, DsmHandle) {
    let val = value as u64;
    let a = (val >> 32) as u32;
    let b = (val & 0xFFFF_FFFF) as u32;
    (sys::Oid::from_u32(a), DsmHandle::from(b))
}

pub fn get_database_name(oid: sys::Oid) -> Option<String> {
    // SAFETY:
    // 1. Postgres returns either a null pointer or a valid null-terminated string.
    // 2. The pointer is checked for null before dereferencing.
    // 3. The string remains valid for the duration of this call.
    let db_name = unsafe {
        let db_name = sys::get_database_name(oid);

        if db_name.is_null() {
            return None;
        }

        CStr::from_ptr(db_name)
    };

    Some(db_name.to_string_lossy().to_string())
}

/// The OID of the installed extension `name`, or `None` if it is not installed.
pub fn extension_oid(name: &str) -> Option<sys::Oid> {
    pgrx::Spi::get_one_with_args::<sys::Oid>(
        "SELECT oid FROM pg_catalog.pg_extension WHERE extname = $1",
        &[name.into()],
    )
    .ok()
    .flatten()
}

/// Identify the extension instance and the SQL transaction admitting a control.
/// Call from a PostgreSQL backend while a transaction is active.
pub fn extension_control_identity() -> anyhow::Result<(u32, u64)> {
    let oid = extension_oid(crate::constants::EXTENSION_NAME)
        .ok_or_else(|| anyhow::anyhow!("Extension 'pgnats' is not installed"))?;
    // SAFETY: control producers run on the PostgreSQL backend thread inside
    // the SQL statement's transaction. PostgreSQL owns and returns this scalar
    // full transaction ID; no PostgreSQL allocation or pointer escapes.
    let origin_xid = unsafe { sys::GetTopFullTransactionId() }.value;
    Ok((oid.to_u32(), origin_xid))
}

/// Resolve precisely one bytea input, preserving SQL identifier boundaries.
/// Both the function and its namespace must be controlled by superusers because
/// the subscriber executes it with its own privileged identity.
pub fn resolve_bytea_name(func_oid: sys::Oid) -> anyhow::Result<Option<String>> {
    let name = pgrx::Spi::get_one_with_args::<String>(
        r#"SELECT CASE WHEN p.pronargs = 1 AND p.proargtypes[0] = 'pg_catalog.bytea'::pg_catalog.regtype
                     AND p.prokind = 'f' AND owner.rolsuper
                     AND (ns_owner.rolsuper OR
                         (ns_owner.rolname = 'pg_database_owner' AND db_owner.rolsuper))
                THEN pg_catalog.format('%I.%I', n.nspname, p.proname) END
           FROM pg_catalog.pg_proc p
           JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
           JOIN pg_catalog.pg_roles owner ON owner.oid = p.proowner
           JOIN pg_catalog.pg_roles ns_owner ON ns_owner.oid = n.nspowner
           JOIN pg_catalog.pg_database db ON db.datname = pg_catalog.current_database()
           JOIN pg_catalog.pg_roles db_owner ON db_owner.oid = db.datdba
          WHERE p.oid = $1"#,
        &[func_oid.into()],
    )?;
    anyhow::ensure!(
        name.is_some(),
        "Callback must have one bytea input and a superuser-owned function and schema"
    );
    Ok(name)
}
