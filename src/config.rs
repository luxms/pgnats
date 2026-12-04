use std::{borrow::Cow, collections::HashMap};

use pgrx::{PgTryBuilder, Spi};

use crate::constants::{
    DEFAULT_NATS_CAPACITY, DEFAULT_NATS_HOST, DEFAULT_NATS_PORT, DEFAULT_NOTIFY_SUBJECT,
};

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sub", derive(serde::Serialize, serde::Deserialize))]
pub enum NatsTlsOptions {
    Tls {
        ca: String,
    },
    MutualTls {
        ca: String,
        cert: String,
        key: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sub", derive(serde::Serialize, serde::Deserialize))]
pub struct NatsConnectionOptions {
    pub host: String,
    pub port: u16,
    pub capacity: usize,
    pub tls: Option<NatsTlsOptions>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sub", derive(serde::Serialize, serde::Deserialize))]
pub struct Config {
    pub nats_opt: NatsConnectionOptions,
    pub notify_subject: String,
    pub patroni_url: Option<String>,
}

pub fn fetch_config(fdw_extension_name: &str) -> Config {
    fetch_config_impl(fdw_extension_name, false)
}

pub(crate) fn fetch_authorized_config(fdw_extension_name: &str) -> Config {
    fetch_config_impl(fdw_extension_name, true)
}

fn fetch_config_impl(fdw_extension_name: &str, check_access: bool) -> Config {
    let mut options = HashMap::new();

    let Some(fdw_server_name) = fetch_fdw_server_name(fdw_extension_name) else {
        if check_access {
            crate::security::check_server_access(None);
        }
        crate::warn!("Failed to get FDW server name for {fdw_extension_name}");
        return parse_config(&options);
    };

    let Ok(fdw_server_name) = std::ffi::CString::new(fdw_server_name) else {
        if check_access {
            crate::security::check_server_access(None);
        }
        crate::warn!("Failed to parse FDW server name");
        return parse_config(&options);
    };

    // SAFETY:
    //
    // 1. We pass a correct arguments to `GetForeignServerByName` and check if the result is null.
    // 2. We ensure that the `options_list` is not null before iterating over it.
    // 3. We ensure that the `defname` and `arg` fields are not null before accessing them.
    // 4. Node casting is safe according to Postgres documentation
    unsafe {
        let server = pgrx::pg_sys::GetForeignServerByName(fdw_server_name.as_ptr(), true);

        if server.is_null() {
            if check_access {
                crate::security::check_server_access(None);
            }
            return parse_config(&options);
        }

        if check_access {
            // Authorize exactly the server whose options are read below.
            crate::security::check_server_access(Some((*server).serverid));
        }

        let options_list = (*server).options;
        if !options_list.is_null() {
            let list: pgrx::PgList<pgrx::pg_sys::DefElem> = pgrx::PgList::from_pg(options_list);

            for def_elem in list.iter_ptr() {
                if def_elem.is_null() || (*def_elem).defname.is_null() {
                    continue;
                }

                let key = std::ffi::CStr::from_ptr((*def_elem).defname)
                    .to_string_lossy()
                    .to_string();

                if (*def_elem).arg.is_null() {
                    continue;
                }

                let node = (*def_elem).arg;

                if (*node).type_ != pgrx::pg_sys::NodeTag::T_String {
                    continue;
                }

                let val = (*(node as *mut pgrx::pg_sys::String)).sval;

                if val.is_null() {
                    continue;
                }

                let value = std::ffi::CStr::from_ptr(val).to_string_lossy().to_string();

                let _ = options.insert(key.into(), value.into());
            }
        }
    };

    parse_config(&options)
}

pub fn parse_config(options: &HashMap<Cow<'_, str>, Cow<'_, str>>) -> Config {
    let host = options
        .get("host")
        .map(|v| v.to_string())
        .unwrap_or_else(|| DEFAULT_NATS_HOST.to_string());

    let port = options
        .get("port")
        .and_then(|port| port.parse::<u16>().ok())
        .unwrap_or(DEFAULT_NATS_PORT);

    let capacity = options
        .get("capacity")
        .and_then(|c| c.parse::<usize>().ok())
        .unwrap_or(DEFAULT_NATS_CAPACITY);

    let tls = if let Some(ca) = options.get("tls_ca_path") {
        let tls_cert_part = options.get("tls_cert_path");
        let tls_key_path = options.get("tls_key_path");

        match (tls_cert_part, tls_key_path) {
            (Some(cert), Some(key)) => Some(NatsTlsOptions::MutualTls {
                ca: ca.to_string(),
                cert: cert.to_string(),
                key: key.to_string(),
            }),
            _ => Some(NatsTlsOptions::Tls { ca: ca.to_string() }),
        }
    } else {
        None
    };

    let notify_subject = options
        .get("notify_subject")
        .map(|v| v.to_string())
        .unwrap_or_else(|| DEFAULT_NOTIFY_SUBJECT.to_string());

    let patroni_url = options.get("patroni_url").map(|v| v.to_string());

    Config {
        nats_opt: NatsConnectionOptions {
            host,
            port,
            capacity,
            tls,
        },
        notify_subject,
        patroni_url,
    }
}

pub fn fetch_fdw_server_name(fdw_name: &str) -> Option<String> {
    PgTryBuilder::new(|| {
        Spi::connect(|conn| {
            let Ok(result) = conn.select(
                "SELECT srv.srvname::text FROM pg_catalog.pg_foreign_server srv JOIN pg_catalog.pg_foreign_data_wrapper fdw ON srv.srvfdw = fdw.oid WHERE fdw.fdwname = $1;",
                None,
                &[fdw_name.into()],
            ) else {
                return None;
            };

            result.into_iter().filter_map(|tuple| {
                tuple.get_by_name::<String, _>("srvname").ok().flatten()
            }).next()
        })
    })
    .catch_others(|_| None)
    .execute()
}
