#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::io::{Error as IoError, ErrorKind};
    use std::path::Path;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use tokio::time::{Instant, sleep};

    use hdfs_native::HdfsError;
    use tokio_util::sync::CancellationToken;

    use super::{
        HdfsConfig, HdfsEndpointKind, HdfsKerberosCredentials, HdfsLocation, build_hdfs_client,
    };
    use crate::error::StorageError;
    use crate::model::{FailureClass, Transience};

    #[tokio::test(start_paused = true)]
    async fn ordinary_reads_surface_network_faults_without_adapter_backoff() {
        for operation in ["get storage root", "get metadata", "open file", "read range"] {
            for kind in [ErrorKind::ConnectionReset, ErrorKind::TimedOut, ErrorKind::UnexpectedEof] {
                let attempts = Arc::new(AtomicUsize::new(0));
                let observed = attempts.clone();
                let started = Instant::now();
                let result = super::retry_hdfs_read(operation, None, None, move || {
                    observed.fetch_add(1, Ordering::SeqCst);
                    async move { Err::<(), _>(HdfsError::IOError(IoError::from(kind))) }
                }).await;
                assert!(result.is_err());
                assert_eq!(attempts.load(Ordering::SeqCst), 1, "{operation}: {kind:?}");
                assert_eq!(started.elapsed(), Duration::ZERO);
            }
        }
    }

    #[test]
    fn client_failover_defaults_visit_each_configured_node_once() -> Result<(), StorageError> {
        let direct = HdfsLocation::parse("hdfs://user@127.0.0.1:9000/root", &HdfsConfig::default())?;
        let settings = super::hdfs_client_overrides(&direct, &HdfsConfig::default())?;
        assert_eq!(settings.get("dfs.client.failover.max.attempts").map(String::as_str), Some("0"));
        for count in [1, 2, 3] {
            let mut config = HdfsConfig::default();
            let members: Vec<_> = (0..count).map(|node| format!("nn{node}")).collect();
            config.overrides.insert("dfs.ha.namenodes.cluster".into(), members.join(","));
            for member in &members {
                config.overrides.insert(format!("dfs.namenode.rpc-address.cluster.{member}"), format!("{member}:9000"));
            }
            let location = HdfsLocation::parse("hdfs://user@cluster/root", &config)?;
            let settings = super::hdfs_client_overrides(&location, &config)?;
            assert_eq!(settings.get("dfs.client.failover.max.attempts"), Some(&(count - 1).to_string()));
            config.overrides.insert("dfs.client.failover.max.attempts".into(), "7".into());
            let settings = super::hdfs_client_overrides(&location, &config)?;
            assert_eq!(settings.get("dfs.client.failover.max.attempts").map(String::as_str), Some("7"));
        }
        Ok(())
    }

    #[test]
    fn observer_provider_is_normalized_for_the_selected_nameservice() -> Result<(), StorageError> {
        let observer = "org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider";
        let configured = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider";
        let provider_key = "dfs.client.failover.proxy.provider.cluster";
        let unrelated_key = "dfs.client.failover.proxy.provider.other";
        let mut config = HdfsConfig {
            overrides: HashMap::from([
                ("dfs.ha.namenodes.cluster".into(), "nn1,nn2".into()),
                ("dfs.namenode.rpc-address.cluster.nn1".into(), "one:9000".into()),
                ("dfs.namenode.rpc-address.cluster.nn2".into(), "two:9000".into()),
                (provider_key.into(), observer.into()),
                (unrelated_key.into(), observer.into()),
            ]),
            ..Default::default()
        };
        let ha = HdfsLocation::parse("hdfs://user@cluster/root", &config)?;
        let settings = super::hdfs_client_overrides(&ha, &config)?;
        assert_eq!(settings[provider_key], configured);
        assert_eq!(settings[unrelated_key], observer);
        assert_eq!(settings["dfs.client.failover.max.attempts"], "1");
        assert_eq!(config.overrides[provider_key], observer);
        let direct = HdfsLocation::parse("hdfs://user@one:9000/root", &config)?;
        assert_eq!(super::hdfs_client_overrides(&direct, &config)?[provider_key], observer);
        config.overrides.insert(provider_key.into(), configured.into());
        assert_eq!(super::hdfs_client_overrides(&ha, &config)?[provider_key], configured);
        Ok(())
    }

    #[test]
    fn append_open_waits_only_for_a_bounded_lease_recovery_window() {
        let lease = hdfs_native::HdfsError::AlreadyExists("lease is still owned".to_string());
        assert_eq!(
            super::append_open_retry_delay(&lease, 0, std::time::Duration::ZERO),
            Some(std::time::Duration::from_secs(1))
        );
        assert_eq!(
            super::append_open_retry_delay(&lease, 5, std::time::Duration::from_secs(31)),
            Some(std::time::Duration::from_secs(8))
        );
        let recovering = hdfs_native::HdfsError::RPCError(
            "org.apache.hadoop.hdfs.protocol.RecoveryInProgressException".to_string(),
            "redacted".to_string(),
        );
        assert_eq!(
            super::append_open_retry_delay(&recovering, 6, std::time::Duration::from_secs(63)),
            Some(std::time::Duration::from_secs(1))
        );
        assert_eq!(
            super::append_open_retry_delay(&recovering, 7, super::HDFS_LEASE_RECOVERY_TIMEOUT),
            None
        );
        let missing = hdfs_native::HdfsError::FileNotFound("missing".to_string());
        assert_eq!(
            super::append_open_retry_delay(&missing, 0, std::time::Duration::ZERO),
            None
        );
    }

    #[test]
    fn explicit_lease_recovery_polling_is_bounded() {
        assert_eq!(
            super::lease_recovery_poll_delay(std::time::Duration::ZERO),
            Some(std::time::Duration::from_millis(250))
        );
        assert_eq!(
            super::lease_recovery_poll_delay(std::time::Duration::from_millis(119_750)),
            None
        );
        assert_eq!(
            super::lease_recovery_poll_delay(super::HDFS_LEASE_RECOVERY_TIMEOUT),
            None
        );
    }

    #[tokio::test]
    async fn adapter_retry_is_bounded_and_eventually_succeeds() {
        assert_eq!(super::HDFS_ADAPTER_MAX_ATTEMPTS, 5);
        assert_eq!(
            super::HDFS_ADAPTER_ATTEMPT_TIMEOUT,
            std::time::Duration::from_secs(5)
        );
        assert_eq!(
            super::HDFS_ADAPTER_RETRY_DELAYS
                .iter()
                .sum::<std::time::Duration>(),
            std::time::Duration::from_millis(3_750)
        );
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let started = std::time::Instant::now();
        let result =
            super::retry_hdfs_read("test read", Some(Path::new("item")), None, move || {
                let attempt = observed.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt < 2 {
                        Err(HdfsError::DataTransferError("safe read recovery".into()))
                    } else {
                        Ok(7_u8)
                    }
                }
            })
            .await;
        assert_eq!(result.ok(), Some(7));
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert!(started.elapsed() >= std::time::Duration::from_millis(750));
    }

    #[tokio::test]
    async fn adapter_retry_short_circuits_permanent_errors() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let result = super::retry_hdfs_read::<(), _, _>(
            "test read",
            Some(Path::new("missing")),
            None,
            move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async {
                    Err(hdfs_native::HdfsError::FileNotFound(
                        "/absolute/missing".to_string(),
                    ))
                }
            },
        )
        .await;
        assert!(matches!(result, Err(StorageError::FileNotFound(path)) if path == "missing"));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn adapter_retry_exhaustion_preserves_structured_error() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let result = super::retry_hdfs_read::<(), _, _>(
            "open file",
            Some(Path::new("item")),
            None,
            move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async {
                    Err(hdfs_native::HdfsError::DataTransferError(
                        "ignored".to_string(),
                    ))
                }
            },
        )
        .await;
        assert!(matches!(
            result,
            Err(StorageError::HdfsOperation(crate::error::HdfsOperationError {
                operation: "open file",
                relative_path: Some(path),
                retryable: true,
                ..
            })) if path == Path::new("item")
        ));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            super::HDFS_ADAPTER_MAX_ATTEMPTS
        );
    }

    #[tokio::test]
    async fn adapter_retry_cancellation_stops_wait_and_inflight_attempt() {
        let token = CancellationToken::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let cancel = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            cancel.cancel();
        });
        let result =
            super::retry_hdfs_read::<(), _, _>("test read", None, Some(&token), move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async {
                    Err(hdfs_native::HdfsError::DataTransferError(
                        "ignored".to_string(),
                    ))
                }
            })
            .await;
        assert!(matches!(result, Err(StorageError::Cancelled)));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        let token = CancellationToken::new();
        let cancel = token.clone();
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            cancel.cancel();
        });
        let result =
            super::retry_hdfs_read::<(), _, _>("test read", None, Some(&token), || async {
                std::future::pending::<Result<(), hdfs_native::HdfsError>>().await
            })
            .await;
        assert!(matches!(result, Err(StorageError::Cancelled)));
    }

    #[test]
    fn parses_and_normalizes_direct_locations() {
        let cases = [
            (
                "hdfs://alice@namenode.example:9000/data//./incoming/",
                "hdfs://namenode.example:9000",
                "alice",
                "/data/incoming",
            ),
            (
                "hdfs://data%20mover@10.131.9.30:9000/%E6%95%B0%E6%8D%AE",
                "hdfs://10.131.9.30:9000",
                "data mover",
                "/数据",
            ),
            (
                "hdfs://alice@[2001:db8::1]:8020/",
                "hdfs://[2001:db8::1]:8020",
                "alice",
                "/",
            ),
        ];

        for (input, endpoint, user, root) in cases {
            let Ok(parsed) = HdfsLocation::parse(input, &HdfsConfig::default()) else {
                panic!("valid direct HDFS URL was rejected: {input}");
            };
            assert_eq!(parsed.endpoint(), endpoint);
            assert_eq!(parsed.user(), user);
            assert_eq!(parsed.root(), root);
        }
    }

    #[test]
    fn rejects_unsupported_or_ambiguous_locations() {
        let invalid = [
            "viewfs://alice@namenode:9000/",
            "hdfs://namenode:9000/",
            "hdfs://@namenode:9000/",
            "hdfs://alice:secret@namenode:9000/",
            "hdfs://alice@namenode/",
            "hdfs://alice@:9000/",
            "hdfs://alice@namenode:9000/root?x=1",
            "hdfs://alice@namenode:9000/root#fragment",
            "hdfs://alice@namenode:9000/root/%2e%2e/outside",
            "hdfs://alice@namenode:9000/root/%ZZ",
            "hdfs://%FF@namenode:9000/",
        ];

        for input in invalid {
            assert!(HdfsLocation::parse(input, &HdfsConfig::default()).is_err(), "accepted {input}");
        }
    }

    #[test]
    fn errors_do_not_echo_rejected_userinfo() {
        let input = "hdfs://alice:do-not-log@namenode:9000/root";
        let Err(error) = HdfsLocation::parse(input, &HdfsConfig::default()) else {
            panic!("password was accepted");
        };
        assert!(!error.to_string().contains("do-not-log"));
    }

    #[test]
    fn missing_upstream_path_keeps_not_found_classification() {
        let error = super::hdfs_operation_error(
            "get metadata",
            Some(Path::new("missing")),
            &hdfs_native::HdfsError::FileNotFound("/isolated/root/missing".to_string()),
        );
        assert!(matches!(
            error,
            crate::error::StorageError::FileNotFound(path)
                if path == "missing"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn temporary_ha_lookup_failure_is_a_transient_session_failure() {
        let cause = HdfsError::LookupError(dns_lookup::LookupError::new(libc::EAI_AGAIN));
        let error = super::hdfs_build_error(&cause);
        assert_eq!(super::hdfs_role_classify(&error),
            (FailureClass::Connectivity, Transience::Transient, true));
        assert!(matches!(error, StorageError::HdfsOperation(details) if details.operation == "build HDFS client"));
    }

    #[test]
    fn namenode_permission_denied_preserves_only_relative_path() {
        let error = super::hdfs_operation_error(
            "get metadata",
            Some(Path::new("restricted")),
            &HdfsError::PermissionDenied("/private/root/restricted".to_string()),
        );
        assert!(matches!(error, StorageError::PermissionDenied(path) if path == "restricted"));
    }

    #[test]
    fn rpc_classes_map_without_inspecting_messages() {
        for (class, expected) in [
            ("org.apache.hadoop.fs.FileNotFoundException", "not-found"),
            (
                "org.apache.hadoop.security.AccessControlException",
                "permission",
            ),
            ("org.apache.hadoop.fs.ChecksumException", "checksum"),
            (
                "org.apache.hadoop.util.DiskChecker$DiskOutOfSpaceException",
                "space",
            ),
        ] {
            let error = super::hdfs_operation_error(
                "open file",
                Some(Path::new("safe.bin")),
                &hdfs_native::HdfsError::RPCError(
                    class.to_string(),
                    "secret message with hdfs://user:password@host/absolute".to_string(),
                ),
            );
            assert!(
                match expected {
                    "not-found" => matches!(error, StorageError::FileNotFound(_)),
                    "permission" => matches!(error, StorageError::PermissionDenied(_)),
                    "checksum" => matches!(error, StorageError::ChecksumError(_)),
                    "space" => matches!(error, StorageError::InsufficientSpace(_)),
                    _ => false,
                },
                "class {class} mapped to {error:?}"
            );
            let displayed = error.to_string();
            assert!(!displayed.contains("password"));
            assert!(!displayed.contains("/absolute"));
        }
    }

    #[test]
    fn backend_connection_preserves_permanent_authentication_failure() {
        let error = super::hdfs_operation_error(
            "get storage root",
            None,
            &HdfsError::SASLError("unexpected service principal".into()),
        );
        let error = super::hdfs_connect_error(error);
        assert!(error.session_failure().is_some_and(|failure| {
            failure.class() == FailureClass::Authentication
                && failure.transience() == Transience::Permanent
                && failure.operation() == crate::model::Operation::Connect
        }), "{error:?}");
    }

    #[test]
    fn native_io_timeout_is_not_reported_as_a_disconnected_connection() {
        for (kind, expected) in [
            (ErrorKind::TimedOut, FailureClass::Timeout),
            (ErrorKind::ConnectionReset, FailureClass::Connectivity),
            (ErrorKind::BrokenPipe, FailureClass::Connectivity),
            (ErrorKind::UnexpectedEof, FailureClass::Connectivity),
            (ErrorKind::NetworkUnreachable, FailureClass::Connectivity),
        ] {
            let error =
                super::hdfs_operation_error("list", None, &HdfsError::IOError(IoError::from(kind)));
            let (class, transience, session) = super::hdfs_role_classify(&error);
            assert_eq!(class, expected);
            assert_eq!(transience, Transience::Transient);
            assert!(session);
        }
    }

    #[test]
    fn nontransport_io_and_unknown_rpc_errors_are_not_network_failures() {
        for native in [
            HdfsError::IOError(IoError::from(ErrorKind::InvalidData)),
            HdfsError::IOError(IoError::from(ErrorKind::Interrupted)),
            HdfsError::RPCError("vendor.CustomFailure".into(), "ignored".into()),
        ] {
            let error = super::hdfs_operation_error("read", None, &native);
            let (class, _, session) = super::hdfs_role_classify(&error);
            assert_eq!(class, FailureClass::Protocol);
            assert!(!session);
        }
    }

    #[test]
    fn known_remote_network_exceptions_preserve_their_typed_cause() {
        for (exception, expected) in [
            ("java.net.SocketTimeoutException", FailureClass::Timeout),
            ("java.net.ConnectException", FailureClass::Connectivity),
            ("org.apache.hadoop.ipc.StandbyException", FailureClass::Protocol),
            ("org.apache.hadoop.ipc.ObserverRetryOnActiveException", FailureClass::Protocol),
        ] {
            let native = HdfsError::RPCError(exception.into(), "redacted".into());
            let error = super::hdfs_operation_error("read", None, &native);
            let (class, transience, session) = super::hdfs_role_classify(&error);
            assert_eq!(class, expected);
            assert_eq!(transience, Transience::Transient);
            assert_eq!(session, expected != FailureClass::Protocol);
        }
    }

    #[test]
    fn unknown_rpc_error_is_structured_conservative_and_redacted() {
        let error = super::hdfs_operation_error(
            "rename",
            Some(Path::new("relative/source")),
            &hdfs_native::HdfsError::RPCError(
                "vendor.CustomFailure".to_string(),
                "token=secret /outside/root".to_string(),
            ),
        );
        let StorageError::HdfsOperation(details) = &error else {
            panic!("unknown RPC error lost structured HDFS context");
        };
        assert_eq!(details.operation, "rename");
        assert_eq!(
            details.relative_path.as_deref(),
            Some(Path::new("relative/source"))
        );
        assert_eq!(details.kind, crate::error::HdfsErrorKind::Rpc);
        assert_eq!(
            details.hadoop_class.as_deref(),
            Some("vendor.CustomFailure")
        );
        assert!(!details.retryable);
        let displayed = error.to_string();
        assert!(displayed.contains("relative/source"));
        assert!(!displayed.contains("secret"));
        assert!(!displayed.contains("/outside/root"));
    }

    #[test]
    fn malformed_rpc_class_is_not_reflected_in_diagnostics() {
        let error = super::hdfs_operation_error(
            "list directory",
            None,
            &hdfs_native::HdfsError::FatalRPCError(
                "bad\nclass hdfs://user:secret@host".to_string(),
                "ignored".to_string(),
            ),
        );
        let StorageError::HdfsOperation(details) = error else {
            panic!("fatal RPC error lost structured HDFS context");
        };
        assert!(details.hadoop_class.is_none());
        assert!(!details.retryable);
    }

    #[test]
    fn transient_io_and_data_transfer_errors_are_the_only_retryable_samples() {
        let io = super::hdfs_operation_error(
            "read range",
            Some(Path::new("file")),
            &hdfs_native::HdfsError::IOError(std::io::Error::from(std::io::ErrorKind::TimedOut)),
        );
        let transfer = super::hdfs_operation_error(
            "write data",
            Some(Path::new("file")),
            &hdfs_native::HdfsError::DataTransferError("secret".to_string()),
        );
        for error in [io, transfer] {
            assert!(matches!(
                &error,
                StorageError::HdfsOperation(crate::error::HdfsOperationError {
                    retryable: true,
                    ..
                })
            ));
            assert!(!error.to_string().contains("secret"));
        }
    }
    #[test]
    fn positional_read_planning_truncates_at_eof_without_overflow() {
        assert_eq!(super::plan_read_range(10, 0, 0).ok(), Some(None));
        assert_eq!(super::plan_read_range(10, 10, 4).ok(), Some(None));
        assert_eq!(super::plan_read_range(10, 12, u64::MAX).ok(), Some(None));
        assert_eq!(super::plan_read_range(10, 2, 4).ok(), Some(Some((2, 4))));
        assert_eq!(
            super::plan_read_range(10, 8, u64::MAX).ok(),
            Some(Some((8, 2)))
        );
    }
    #[test]
    fn parses_nameservice_from_explicit_complete_overrides() {
        let config = HdfsConfig {
            config_dir: None,
            overrides: HashMap::from([
                (
                    "dfs.ha.namenodes.analytics".to_string(),
                    " nn1, nn2 ".to_string(),
                ),
                (
                    "dfs.namenode.rpc-address.analytics.nn1".to_string(),
                    "10.0.0.1:8020".to_string(),
                ),
                (
                    "dfs.namenode.rpc-address.analytics.nn2".to_string(),
                    "10.0.0.2:8020".to_string(),
                ),
                (
                    "hadoop.security.authentication".to_string(),
                    "simple".to_string(),
                ),
            ]),
            ..Default::default()
        };
        let Ok(location) =
            HdfsLocation::parse("hdfs://migration@analytics/warehouse", &config)
        else {
            panic!("complete explicit NameService configuration was rejected");
        };
        assert_eq!(location.endpoint(), "hdfs://analytics");
        assert_eq!(location.kind(), HdfsEndpointKind::NameService);
        assert_eq!(location.user(), "migration");
        assert_eq!(location.root(), "/warehouse");
    }

    #[test]
    fn rejects_incomplete_nameservice_and_non_simple_authentication() {
        let incomplete = HdfsConfig {
            config_dir: None,
            overrides: HashMap::from([(
                "dfs.ha.namenodes.analytics".to_string(),
                "nn1,nn2".to_string(),
            )]),
            ..Default::default()
        };
        assert!(HdfsLocation::parse("hdfs://user@analytics/", &incomplete).is_err());

        let kerberos = HdfsConfig {
            config_dir: None,
            overrides: HashMap::from([(
                "hadoop.security.authentication".to_string(),
                "kerberos".to_string(),
            )]),
            ..Default::default()
        };
        assert!(HdfsLocation::parse("hdfs://user@namenode:9000/", &kerberos).is_err());
    }

    #[test]
    fn overrides_take_precedence_over_explicit_xml() {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let directory = std::env::temp_dir().join(format!("data-mover-hdfs-config-{suffix}"));
        let Ok(()) = fs::create_dir(&directory) else {
            panic!("failed to create test configuration directory");
        };
        let xml = r"<configuration>
          <property><name>dfs.ha.namenodes.analytics</name><value>old</value></property>
          <property><name>dfs.namenode.rpc-address.analytics.old</name><value>old:8020</value></property>
          <property><name>dfs.client.failover.max.attempts</name><value>4</value></property>
        </configuration>";
        let Ok(()) = fs::write(directory.join("hdfs-site.xml"), xml) else {
            panic!("failed to write test configuration");
        };
        let config = HdfsConfig {
            config_dir: Some(directory.clone()),
            overrides: HashMap::from([
                ("dfs.ha.namenodes.analytics".to_string(), "new".to_string()),
                (
                    "dfs.namenode.rpc-address.analytics.new".to_string(),
                    "new:8020".to_string(),
                ),
            ]),
            ..Default::default()
        };
        let location = HdfsLocation::parse("hdfs://user@analytics/", &config)
            .unwrap_or_else(|error| panic!("{error}"));
        let settings = super::hdfs_client_overrides(&location, &config)
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(settings.get("dfs.client.failover.max.attempts").map(String::as_str), Some("4"));
        let mut config = config;
        config.overrides.insert("dfs.client.failover.max.attempts".into(), "2".into());
        let settings = super::hdfs_client_overrides(&location, &config)
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(settings.get("dfs.client.failover.max.attempts").map(String::as_str), Some("2"));
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn debug_redacts_sensitive_override_values() {
        let config = HdfsConfig {
            config_dir: None,
            overrides: HashMap::from([
                ("service.token".to_string(), "do-not-log".to_string()),
                ("safe.setting".to_string(), "visible".to_string()),
            ]),
            ..Default::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("do-not-log"));
        assert!(debug.contains("service.token"));
        assert!(debug.contains("visible"));
    }

    #[test]
    fn guarded_namenode_principals_use_standard_kerberos_configuration() -> Result<(), StorageError> {
        let first = "nn/primary.example.test@EXAMPLE.TEST".to_string();
        let second = "nn/standby.example.test@EXAMPLE.TEST".to_string();
        let mut config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                keytab: Some("/test/credentials.keytab".into()),
                ..Default::default()
            }),
            expected_namenode_principals: Some(vec![first.clone()]),
            overrides: HashMap::from([
                ("dfs.namenode.kerberos.principal".into(), "nn/_HOST@EXAMPLE.TEST".into()),
                ("dfs.namenode.kerberos.principal.pattern".into(), "*".into()),
                ("ipc.client.fallback-to-simple-auth-allowed".into(), "true".into()),
            ]),
            ..Default::default()
        };
        let settings = config.settings()?;
        assert_eq!(settings["dfs.namenode.kerberos.principal"], first);
        assert_eq!(settings["hadoop.security.authentication"], "kerberos");
        assert_eq!(settings["ipc.client.fallback-to-simple-auth-allowed"], "false");
        config.expected_namenode_principals = Some(vec![first.clone(), second.clone()]);
        let settings = config.settings()?;
        assert_eq!(settings["dfs.namenode.kerberos.principal"], "");
        assert_eq!(settings["dfs.namenode.kerberos.principal.pattern"], format!("{{{first},{second}}}"));
        assert!(build_hdfs_client("hdfs://source@namenode:9000/root", &config).is_ok());
        Ok(())
    }

    #[test]
    fn guarded_namenode_principals_reject_federated_router_and_unknown_failover_provider() {
        let mut config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                keytab: Some("/test/credentials.keytab".into()),
                ..Default::default()
            }),
            expected_namenode_principals: Some(vec!["nn/host@EXAMPLE.TEST".into()]),
            overrides: HashMap::from([
                ("dfs.ha.namenodes.analytics".into(), "nn1,nn2".into()),
                ("dfs.namenode.rpc-address.analytics.nn1".into(), "one:9000".into()),
                ("dfs.namenode.rpc-address.analytics.nn2".into(), "two:9000".into()),
            ]),
            ..Default::default()
        };
        let location = "hdfs://source@analytics/root";
        assert!(HdfsLocation::parse(location, &config).is_ok());
        for provider in [
            "org.apache.hadoop.hdfs.server.namenode.ha.RouterObserverReadConfiguredFailoverProxyProvider",
            "example.UnknownProxyProvider",
        ] {
            config.overrides.insert("dfs.client.failover.proxy.provider.analytics".into(), provider.into());
            assert!(HdfsLocation::parse(location, &config).is_err());
        }
        config.expected_namenode_principals = None;
        assert!(HdfsLocation::parse(location, &config).is_ok());
    }

    #[test]
    fn guarded_namenode_principals_fail_closed_for_incomplete_or_wildcard_identity() {
        let mut config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                keytab: Some("/test/credentials.keytab".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        for principals in [
            vec![],
            vec!["nn/_HOST@EXAMPLE.TEST"],
            vec!["nn/*@EXAMPLE.TEST"],
            vec!["nn/{one,two}@EXAMPLE.TEST"],
            vec!["nn/host"],
            vec!["nn/host@EXAMPLE.TEST", "nn/other?@EXAMPLE.TEST"],
        ] {
            config.expected_namenode_principals = Some(principals.into_iter().map(str::to_owned).collect());
            assert!(build_hdfs_client("hdfs://source@namenode:9000/root", &config).is_err());
        }
        config.expected_namenode_principals = Some(vec!["nn/host@EXAMPLE.TEST".into()]);
        config.overrides.insert("hadoop.security.authentication".into(), "simple".into());
        assert!(config.settings().is_err());
        config.overrides.clear();
        config.kerberos_credentials = None;
        assert!(config.settings().is_err());
    }

    #[test]
    fn kerberos_keytab_uses_url_principal_and_redacts_secret_path() {
        let config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                keytab: Some("/run/secrets/source.keytab".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let location = "hdfs://source%2Fclient%40SOURCE.EXAMPLE@namenode:9000/root";
        let Ok((client, parsed)) = build_hdfs_client(location, &config) else {
            panic!("client-scoped keytab configuration was rejected");
        };
        drop(client);
        assert_eq!(parsed.user(), "source/client@SOURCE.EXAMPLE");
        let debug = format!("{config:?}");
        assert!(debug.contains("HdfsKerberosCredentials"));
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("/run/secrets/source.keytab"));
    }

    #[test]
    fn kerberos_cache_and_simple_authentication_cannot_be_mixed() {
        let config = HdfsConfig {
            overrides: HashMap::from([(
                "hadoop.security.authentication".to_string(),
                "simple".to_string(),
            )]),
            kerberos_credentials: Some(HdfsKerberosCredentials {
                cache: Some("FILE:/run/krb5/source.ccache".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            HdfsLocation::parse("hdfs://source@namenode:9000/root", &config).is_err()
        );
        assert!(!format!("{config:?}").contains("/run/krb5/source.ccache"));
    }

    #[test]
    fn kerberos_credentials_redact_keytab_and_cache_together() {
        let credentials = HdfsKerberosCredentials {
            principal: Some("source/client@SOURCE.EXAMPLE".to_string()),
            keytab: Some("/run/secrets/source.keytab".into()),
            cache: Some("FILE:/run/krb5/source.ccache".to_string()),
        };

        let debug = format!("{credentials:?}");
        assert!(debug.contains("source/client@SOURCE.EXAMPLE"));
        assert!(!debug.contains("/run/secrets/source.keytab"));
        assert!(!debug.contains("/run/krb5/source.ccache"));
    }

    #[test]
    fn kerberos_credentials_require_keytab_or_cache() {
        let config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                principal: Some("source/client@SOURCE.EXAMPLE".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let result = build_hdfs_client("hdfs://source@namenode:9000/root", &config);
        assert!(result.is_err());
    }

    #[test]
    fn combined_keytab_and_cache_are_accepted() {
        let config = HdfsConfig {
            kerberos_credentials: Some(HdfsKerberosCredentials {
                keytab: Some("/run/secrets/source.keytab".into()),
                cache: Some("FILE:/run/krb5/source.ccache".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let result = build_hdfs_client("hdfs://source@namenode:9000/root", &config);
        assert!(result.is_ok());
    }

    #[test]
    fn explicit_configuration_ignores_poisoned_hadoop_environment() {
        const CHILD_MARKER: &str = "DATA_MOVER_HDFS_ENV_TEST_CHILD";
        if std::env::var_os(CHILD_MARKER).is_some() {
            let result = build_hdfs_client(
                "hdfs://explicit@127.0.0.1:9000/isolated",
                &HdfsConfig::default(),
            );
            assert!(result.is_ok());
            return;
        }

        let Ok(executable) = std::env::current_exe() else {
            panic!("failed to locate the unit-test executable");
        };
        let Ok(output) = Command::new(executable)
            .args([
                "--exact",
                concat!(
                    module_path!(),
                    "::explicit_configuration_ignores_poisoned_hadoop_environment"
                )
                .trim_start_matches(concat!(env!("CARGO_CRATE_NAME"), "::")),
            ])
            .env(CHILD_MARKER, "1")
            .env("HADOOP_CONF_DIR", "/poisoned/hadoop/conf")
            .env("HADOOP_HOME", "/poisoned/hadoop/home")
            .env("HADOOP_USER_NAME", "wrong-user")
            .env("HADOOP_PROXY_USER", "wrong-proxy")
            .env("KRB5CCNAME", "/poisoned/krb5cc")
            .env("HADOOP_TOKEN_FILE_LOCATION", "/poisoned/token")
            .output()
        else {
            panic!("failed to start the isolated environment test");
        };
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed;"),
            "isolated environment test did not execute: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    #[tokio::test(start_paused = true)]
    async fn ordinary_single_attempt_keeps_a_healthy_slow_rpc() {
        let result = super::retry_hdfs_read("get metadata", None, None, || async {
            sleep(Duration::from_millis(600)).await;
            Ok(7_u8)
        }).await;
        assert_eq!(result.ok(), Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn nonnetwork_retryable_reads_keep_the_service_policy() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let called = attempts.clone();
        let result = super::retry_hdfs_read("get metadata", None, None, move || {
            let attempt = called.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    Err(HdfsError::DataTransferError("retryable data transfer".into()))
                } else { Ok(7_u8) }
            }
        }).await;
        assert_eq!(result.ok(), Some(7));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

}
